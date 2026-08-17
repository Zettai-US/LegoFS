# CXL BI 驱动的闭环优化规范

状态：执行规范 v2
日期：2026-08-15

## 1. 目标与适用范围

本文规定在本仓库中反复执行的自改进循环：

```text
冻结基线 -> 检查问题 -> 提出单一主假设 -> 修改
         -> coherence 正确性 -> persistency 正确性
         -> 性能与工作量测量 -> 同基线比较 -> 接受/拒绝
         -> 记录新问题并进入下一轮
```

主优化对象是当前 LegoFS 仓库；`platform/CXLMemSim-riscv` 是固定版本、可修改但必须独立记账的 BI 实验平台。循环先覆盖：

- 1 client + 1 server（1C1S）：建立单 writer、单 reader 和 dirty handoff 的最小闭环；
- 2 client + 1 server（2C1S）：暴露共享读、冲突写、无关 range 串行化及 crash isolation 问题；
- 2 client + 2 server（2C2S）：验证每 server 独立 DAX pool/arena/cache、路由、清理和真实扩展性。

当前已知问题和建议见 [`current-problems-and-directions.md`](current-problems-and-directions.md)。每轮只从有证据的问题出发，不以“重写后应该更快”代替假设。

POSIX/3FS/IO500 接口、coherence/persistency 状态机、逐操作 linearization/durability point 和最终热路径预算见
[`interface-derived-design-analysis.md`](interface-derived-design-analysis.md)。每轮设计必须引用其中对应
操作；不能只证明内部 lifecycle RPC 自洽，却不证明应用看到的文件系统语义。

IO500 建议与当前 COW 的逐项裁决、I09 基线和 I10 首次前后实测见
[`io500-design-assessment.md`](io500-design-assessment.md)。

循环的最终目标不是容易实现的局部改良，而是在明确硬件、信任和故障模型下得到**语义最正确、协议最简洁、稳态性能最高**的设计。分轮只用于控制变量和尽早发现错误，不得缩短最终设计视野，也不得把临时桥接协议留在热路径。

## 2. 不可妥协的执行原则

1. **正确性是硬门槛。** coherence 或 persistency 任一 gate 失败，候选不得因吞吐更高而接受。
2. **一轮一个主要变量。** 可以有完成该变量所必需的配套改动，但不能同时改变协议阶段、数据粒度、QEMU 策略和 durability 语义。
3. **每轮都做该边界内的最优设计。** 不接受以最短、最方便、改动最少或容易兼容为理由的方案。若正确终态需要较大改动，就拆成方向一致、分别可验证的里程碑，而不是加入以后还要清理的热路径补丁。
4. **先声明语义，再测性能。** 每个 profile 必须声明 write success 表示 visibility 还是 durability，以及其 persistence domain。
5. **允许快速迭代。** LegoFS、platform 和 component 都可以在未提交工作树上直接 build/run；记录 `git status`、构建时间、运行目录和实际配置即可，不设置 patch、快照或源码 hash 门槛。
6. **失败结果也是产物。** 不覆盖失败运行，不删除被拒绝候选的证据；下一轮要引用本轮新发现的问题。
7. **模型结论不过界。** QEMU/TCG 和 file-backed `ssd-stream` 只支持功能正确性与同配置相对性能结论，不代表真实 CXL 或介质掉电性能。
8. **基线只向前移动。** 候选通过全部适用 gate 后才成为下一轮基线；不能用候选部分通过的结果替换基线。

方案选择顺序固定为：并发/crash/retry 下语义正确，正常路径状态最少，串行 round trip、数据遍历、barrier、无效 snoop 和全局竞争最少，然后才是迁移便利和补丁大小。旧协议可以作为显式 oracle/profile 保留，但不能给新热路径增加动态 fallback 或额外状态。每轮接受后仍要写清距最终最优架构还差什么，不能把一次局部收益当成终点。

## 3. 两类版本变量必须分离

用以下符号记录每次比较：

- `B`：本轮开始时实际构建的 LegoFS 基线状态；
- `C`：本轮实际构建的 LegoFS candidate 状态；
- `P0`：本轮开始时的 BI platform 状态；
- `P1`：本轮修改后的 BI platform 状态。

状态可以是 commit，也可以是带未提交修改的工作树；一次 build 完成后，不再继续改该组二进制和运行配置，直接用新的 build 目录开始下一组即可。

### 3.1 仅修改 LegoFS

必须比较 `B/P0` 与 `C/P0`。两边复用相同平台构建、guest 配置、QEMU 参数和 workload seed。

### 3.2 修改 BI 平台

平台改动可能改变测量本身，因此至少运行：

```text
B/P0  原始锚点
B/P1  平台等价性/偏移校准
C/P1  候选结果
```

只有 `B/P0` 与 `B/P1` 在预先声明的等价性指标内一致，才能用 `B/P1` 与 `C/P1` 归因 LegoFS 收益。若不一致，应先把平台改动拆成独立 I0 轮次并更新基线，不能直接报告应用加速。

### 3.3 禁止的比较

- 不比较 build 后又被继续修改、因而来源含混的二进制；
- 不比较不同 QEMU CPU 数、内存、trace 模式或 persistence profile；
- 不把两次不同平台 commit 的单次 wall time 直接相除；
- 不把 proof 模式的 read-exclusive 与 production GETS 结果混为一组。

## 4. 每轮状态机

每轮使用唯一 ID，推荐格式为 `Ixx-YYYYMMDD-short-name`。状态只能按下列方向推进：

```text
DRAFT -> BASELINE_FROZEN -> IMPLEMENTED -> BUILT
      -> COHERENCE_PASS -> PERSISTENCY_PASS -> MEASURED
      -> ACCEPTED | REJECTED | SPLIT | INCONCLUSIVE
```

- `REJECTED`：正确性失败，或性能/复杂度不满足接受条件；
- `SPLIT`：实验证明一轮包含多个不可独立解释的变量，应拆轮；
- `INCONCLUSIVE`：噪声、平台偏移或证据缺失，不能接受也不能归咎设计；
- 只有 `ACCEPTED` 可以更新下一轮 `B`。

任何失败后都回到“检查问题”，先记录根因和新证据，再决定修复原候选还是创建新轮次。

## 5. 一轮的具体步骤

### 5.1 冻结基线与检查问题

开始前记录：

```bash
git rev-parse HEAD
git status --porcelain=v1
git submodule status platform/CXLMemSim-riscv
git -C platform/CXLMemSim-riscv submodule status
```

这些输出用于知道实际测了什么，不要求为空。`-`（未初始化）和 `U`（冲突）必须先处理；`+` 和普通未提交修改允许直接实验。随后：

1. 复跑适用的 baseline correctness case；
2. 查看上轮 `decision.md`、失败日志和 counter 差异；
3. 从问题文档选择一个主问题编号；
4. 找出瓶颈属于等待时间、数据放大、串行化、coherence 流量还是 persistence barrier；
5. 写出可证伪的主假设和预期 counter 变化。

合格的假设示例：

> P02：将正常写的四个生命周期控制阶段合成一个有幂等 op-id 的提交命令，会把每次 write 的串行控制往返从 4 降为 1，同时保持 published generation 与旧协议一致。

“简化协议并提升性能”不是可测假设。

### 5.2 设计修改

实现前必须列出：

- 改动边界和不改动项；
- 被删除状态原来承担的责任，以及由什么机制接管；
- linearization point；
- visibility point 与 durability point；
- crash/retry 后的幂等键和允许终态；
- 预测会改变与不应改变的 snoop/RPC/persist/checksum counter。

优先选择能减少状态、串行阶段和重复数据遍历的设计。若新增协议状态、fallback 或同步点，必须在轮次记录中说明为何无法用更小的状态空间实现。

### 5.3 实现与本地快速检查

按风险从近到远执行：

1. 格式化、静态检查和目标模块单元测试；
2. host 上的 memory/file-backed 功能测试；
3. lifecycle 状态机、recovery 和 negative-control 测试；
4. BI guest 构建；
5. 1C1S，再到 2C1S；涉及 placement、设备或 server-scoped state 时继续到 2C2S。

功能 bug 不应留到完整 QEMU 启动后才发现。若本轮需要 BI runner 或模型修改，应先完成第 3.2 节的平台等价性轮次。

### 5.4 记录本次实际构建与运行

不制作源码 patch、快照或内容 hash。每组结果只需记录足以避免跑错 binary 的实际状态：

- parent LegoFS、BI platform 和各 component 的 HEAD，以及当时的简短 `git status`；
- 实际 LegoFS 源目录；该目录必须是当前父仓库，不能是另一份嵌套 checkout；
- 自 2026-08-16 起，giga2 的唯一源码、构建和评测工作树是
  `/root/io500-legofs-cxlmemsim`。原同名旧目录已删除，原 `/root/legofs` 已原位重命名到这里；
  里程碑文档中的 `/root/legofs` 仅表示重命名前的历史运行路径；
- 实际 build/run 目录、构建命令和被执行 binary 路径；
- topology、host ID、DAX range、QEMU argv 和关键环境变量；
- trace/proof、persistence 和 fallback profile。

每次运行必须进入新的、不可覆盖的 run 目录。build cache 可以原地增量复用；若基线已有完整
`result.json`、日志和 manifest，且本轮不需要重新运行该 binary，就不为保存旧 binary 强制做一次全量
QEMU/U-Boot/Linux 构建。只有需要交错重跑 B/C 时，才为两者设置独立 `LEGOFS_TYPE3_OUT`。这里的
记录用于避免跑错 binary，不要求为了实验先清理、提交工作树或复制大型构建树。

构建完成的判据是原 build 进程取得 exit code 0 且输出最终 manifest，不是启动命令返回了 job/session
标识。benchmark 前必须确认本轮 build 子进程已退出；与构建重叠的运行保留为诊断证据，但不得进入
性能样本。该规则不引入 patch、源码快照或 hash 工作流。

### 5.5 coherence 正确性 gate

所有场景的共同要求：

- operation ID、logical range、generation、host ID 和物理 mapping range 可关联；
- 无 timeout、protocol error、delivery failure、pending request 和残留进程；
- strict direct profile 中 Blob、staging、legacy 和 BadFS path/fd 的 host-filesystem fallback 均为零；
- 每个 syscall 按 handled/rejected/non-BadFS-forward/forbidden-BadFS-forward 分类，最后一项必须为零；
- 每个实际执行 I/O 的 process、MPI rank 和 application thread 都有 interception coverage 证据；
- store success 前必须完成该 workload 所要求的 snoop、ACK 和 completion；
- 结束后 active grant、lease、quarantine 和不可解释的 owned line 为零；
- 每个 endpoint 的 host ID 唯一，重复 host ID 必须在启动时 fail closed。

具体 opcode 由 workload 决定，而不是统一要求 invalidation：

- dirty writer handoff：精确验证 `unmap/fence < SNP_DATA_INV < 64B dirty ACK < completion < success`；
- shared immutable read：warm-up 后允许 GETS/共享状态，不得持续产生 `SNP_DATA_INV`；
- disjoint write：一个 client 的 range 不得收到由另一个无关 range 引起的数据 snoop；
- same-range conflict：两个 op 必须形成唯一全序，最终 generation/data 与该顺序一致；
- reclaim/reuse：旧 generation 的全部 reader 退出并完成 revoke/fence 后才能复用。

每轮至少保留一个 read-exclusive proof case，以确认 BI 观测链本身没有失效；它不作为 production 性能结果。

### 5.6 persistency 正确性 gate

每个运行 profile 必须在结果中声明：

```text
success_semantics = visible | durable
visibility_domain = ...
persistence_domain = ...
functional_model_only = true | false
```

对于 durable success，恢复后必须满足：已确认的操作不丢失、未持久化的数据不被发布、generation 不撕裂、重试幂等、旧 extent 不提前复用。对于 visible success，crash 后可以丢失尚未 fsync 的数据，但不能恢复出部分发布或伪造 durable success。

至少在下列 cut point 注入 crash/failure：

1. data write 完成前；
2. data write 完成、data persist 前；
3. data persist 完成、commit descriptor persist 前；
4. descriptor persist 完成、客户端 ACK 前；
5. server 已提交但 reply 丢失；
6. client 持有 grant/lease 时崩溃；
7. server 重启并重放 log/checkpoint；
8. persist/flush 返回错误或只完成部分 cache line。

恢复 oracle 逐文件验证 namespace、长度、generation、application byte pattern、allocation ownership、
retire list 和 free list。内部 payload checksum 不是必需 oracle；若启用 WAL frame CRC 或 integrity profile，
必须单独标明其覆盖范围。模型无法模拟真实 power fail 时，结果必须保持
`functional_model_only=true`。

### 5.7 性能与工作量验证

性能阶段不得复用 correctness trace 的同步 fsync 模式，除非 trace 本身就是被测变量；结果必须记录 trace 等级。建议采用交错顺序：

```text
warmup(B), warmup(C), B, C, C, B, B, C, ...
```

默认每个 case 各运行 5 次；若 wall-time 噪声使结论不稳定，继续成对增加样本而不是挑最好值。报告 median、p50/p95/p99（有逐操作样本时）和 MAD，并保留原始样本。

指标分四层记录：

| 层 | 必须指标 |
|---|---|
| 应用 | useful bytes/s、IOPS、operation latency p50/p95/p99、错误数 |
| syscall/协议 | handled/rejected/forward、RPC/op、SQE/CQE/op、串行 round trips、retry、fallback |
| 数据/持久化 | useful/logical/mapped/backing bytes、mmap/munmap、production/integrity checksum bytes、V-D backlog、flush/barrier/op、group size |
| 竞争/coherence | mutex wait/hold、queue depth、CPU time、snoop opcode/op、dirty lines/op、ACK/completion latency |

QEMU wall time 只用于相同环境的相对趋势；优先使用与模拟速度无关的工作量指标，如 RPC/op、bytes/op、barrier/op 和 snoop/op。

### 5.8 比较、接受和反馈

每轮在实现前选定一个 primary metric，并列出 protected metrics。默认接受条件为：

1. 所有适用 correctness gate 通过；
2. primary metric 改善超过 `max(5%, 2 * baseline MAD / baseline median)`；或基础设施轮证明严格等价并新增了必需观测能力；
3. 任一 protected metric 不得退化超过 3%，除非轮次记录事先给出语义或资源权衡并获得明确接受；
4. 没有新增未计数 fallback、全局串行点或不可恢复状态；
5. 复杂度检查通过。

复杂度检查不机械追求行数，而检查：正常路径串行阶段数、协议状态数、fallback 分支数、全局锁覆盖范围、恢复分支数和配置组合数。代码增长若换来更少的运行状态和更强的可观测性可以接受；反之，微小吞吐提升不能自动抵偿状态空间膨胀。仅仅最短或最方便、但偏离最终正确/高性能架构的候选应直接拒绝或拆分。

决策完成后按以下顺序选择下一问题：

```text
correctness > persistency > fail-closed/可恢复性
            > tail latency > 数据/控制放大 > 竞争 > 平均吞吐 > 代码整洁
```

若候选被接受，下一轮基线同时要求 1C1S 与 2C1S 的必选 case 通过；只优化并通过 1C1S 不得推进总基线。
涉及多 server 的候选还必须通过 2C2S；“两个 server 都启动”不等于扩展性通过，必须分别记录每个
server 的 data、namespace、commit 工作量和倾斜度。

### 5.9 目标热路径预算

这些是最终架构的目标，不是为了容易实现而放宽的下一轮门槛：

| 路径 | 目标预算 |
|---|---|
| immutable shared read | open/layout miss 之外 0 次同步 RPC；稳态 0 次 mmap/munmap；0 次 invalidating snoop；POSIX 最多一次数据 copy，native API 可零 copy |
| private extent write | 每批 1 次异步提交/完成；payload 只写一遍；production payload checksum 为 0；无全局锁 |
| publish | 只修改小 descriptor；同 range 在一个 shard owner 排序；无关 range 完全并行 |
| durability | 普通 visible write 不逐 op barrier；fsync/durable profile 按批次一次 data/descriptor 顺序提交 |
| reclaim/reuse | reader epoch 退出后一次 range revoke/fence；不为每个普通 read 做远程 lease RPC |
| coherence | 只对真实 writer handoff、reclaim 或 descriptor ownership 产生必要 snoop；共享读不主动 GETM |

若实验结果变快但远离这些预算，例如关闭 IO500 application verification、强制 write-through 或增加
另一层同步 fallback，仍不能接受。删除 lifecycle payload hash 是目标设计的一部分，但必须先由
owner/generation、BI fence、atomic publication、epoch reclaim 和外部 byte-pattern oracle接管责任。
若硬件或正确性证明表明某项预算不可达，应以测得的反例更新预算，而不是因为实现麻烦下调目标。

## 6. 强制场景矩阵

### 6.1 1C1S

| Case | 目的 | 主要正确性检查 |
|---|---|---|
| `1c1s-dirty-handoff-proof` | 保持已知 BI 证据链 | 1,024 个 64B dirty line 精确关联；严格事件顺序 |
| `1c1s-production-read` | 验证正常共享读策略 | GETS/共享命中；warm-up 后无 invalidation storm |
| `1c1s-partial-64k` | 暴露 1 MiB COW/checksum 放大 | production checksum 目标为 0；mapped/logical/backing/persist bytes 与 useful bytes |
| `1c1s-aligned-1m` | 对照完整 extent | 无 partial-write 特有放大；application byte pattern 正确 |
| `1c1s-recovery` | 验证 crash cuts 与重试 | durable/visible contract、generation 和 free list |

### 6.2 2C1S

三个 guest/endpoint 必须使用唯一 host ID；两 client 同时存活并与同一 server 及 coherence domain 交互。

| Case | 访问模式 | 必须证明 |
|---|---|---|
| `2c1s-disjoint-write` | 同文件相邻 non-overlap interval，并补测相距较远的 range | blocking write 均完成且数据正确；无 false-conflict error；无 cross-range snoop；无全局锁导致的完全串行化 |
| `2c1s-same-range` | C0/C1 同时写同一 range | 唯一 linearization order；最终 generation 和 payload 匹配赢家 |
| `2c1s-writer-reader-handoff` | C0 publish，C1 读取/接管 | C1 不读旧 generation；所需 BI 顺序精确关联 |
| `2c1s-shared-read` | 两 client 反复读 immutable generation | application bytes/generation 相同；warm-up 后不产生 invalidating snoop |
| `2c1s-client-crash` | 一个 client 带 grant/lease 崩溃 | 另一 client 可继续；超时回收不提前复用；重连无 stale owner |

### 6.3 2C2S

两个 client、两个 server 分别使用独立 region/device identity；禁止把一条 scalar region override
误用于两个 pool。

| Case | 必须证明 |
|---|---|
| `2c2s-routing` | 两个 server 都有非零且可归因的 namespace、DAX data 和 durable commit 操作 |
| `2c2s-independent-pools` | grant 只能映射所属 server 的本地 device；跨 pool grant 必须 fail closed |
| `2c2s-shared-file` | 记录单 shared file 的 range placement、每 server bytes/ops 和热点倾斜 |
| `2c2s-failure-cleanup` | 任一 owner/server 退出不会遗留 lease、arena、mapping 或进程 |

功能 gate 与扩展性 gate 分开：前者要求两端正确工作，后者要求增加 server 后 primary throughput 提升且
没有把单 hot file 固定在一个 pathname owner。未满足后者时只能写“支持多 server”，不能写“可扩展”。

### 6.4 规模层级

- `smoke`：64 KiB，提交前快速 correctness；
- `standard`：1 MiB，所有正式轮次；
- `extended`：16 MiB 与更长 steady-state，周期性或候选接受前运行。

`--bytes` 只改变负载规模，不能替代上述访问模式。随机测试必须记录 seed。

### 6.5 IO500 接口与 phase gate

IO500 不能替代第 6.1/6.2 节的定向 history，但每个可接受候选都要运行与改动相关的真实 phase：

| phase | 必须检查 |
|---|---|
| IOR easy write/read | file-per-rank throughput、`-e` durable target、`-C -Q 1 -R` 跨 client visibility |
| IOR hard write/read | shared file 47,008 B、disjoint range scaling、size/extent contention、`-R` |
| random 4 KiB/1 MiB | small-write/large-extent amplification、residency、fixed seed、`-e -R` |
| MDTest easy | unique directory/AG scaling、`-Y` global sync、stat/delete |
| MDTest hard | shared directory shard、3901 B write/read、`-Y`、`-X`、unlink/reclaim |
| find easy/hard | readdir snapshot、name/size/mtime filter count、metadata read scaling |
| MDWorkbench create/bench/delete | create/read/stat/rename/delete 组合、最大单操作时间、目录与 allocator 尾延迟 |

ISC26 extended 的当前固定门槛是 22 个输出 phase 全部存在，并实际覆盖 `read/write/close/fstat/lseek`、
`access/fsync/sync`、`mkdir/rmdir/unlink`、`statfs/getdents64/openat/newfstatat` 以及三类 find、两个 rank
共至少 6 次 libc `realpath`。每个实际 syscall 必须落入 handled/rejected/non-BadFS-forward 中之一，
BadFS-owned forward 必须为零。不是该版 IO500 实际调用的 rename/truncate/link/symlink/chmod/chown/
application `mmap` 由定向接口矩阵覆盖，不得为了“表格全绿”伪造 benchmark 调用。

运行分两级：短 smoke 用于快速定位，但明确标记 `not_an_io500_score=true`；正式 score 必须遵守该版
IO500 的 stonewall/wearout、phase 顺序和 verifier，不得用一秒或删 phase 的功能测试冒充。

正式 profile 中的 300 秒是 **IO500 各对应 phase 的 stonewall 参数**，不是整套 runner 的总时限。
write phase 在 300 秒内形成 stonewall 工作量；配对 read/stat/delete phase 按官方状态文件重放，若实现
回归，它们完全可能超过 300 秒。MD-Workbench 的规模继续由官方自适应过程决定。runner 的外层 timeout
只用于识别真正挂死，必须大于整套合理最坏运行时间，不能截断 phase 或参与分数解释。pool 也必须足以
让写阶段触达 stonewall；ENOSPC、缩短 phase、减少官方对象上限或缺 phase 都是无效运行，不是容量优化。

IOR `-R` 与 MDTest `-X` 永远保留。MDTest `-Y` 调用的 `sync`、IOR `-e` 调用的 `fsync` 必须命中
LegoFS V/D 状态机；若任一落到 host kernel，本次 phase 无效。

## 7. Negative controls

没有 negative control 的“通过”可能只是验证器失效。每次平台/验证器修改至少主动制造一次预期失败：

- 丢弃或延迟 MODEL ACK；
- 颠倒 completion 与 success，或跳过所需 snoop；
- 跳过 data/descriptor persist；
- 在 commit 后丢 reply 并重试同一 op-id；
- 给两个 endpoint 配置相同 host ID；
- 让 strict profile 尝试 Blob/staging fallback；
- 让 BadFS base path/fd 的 unsupported syscall 尝试 forward；
- 在 revoke/owner-epoch 结束后尝试 stale mapping write；
- 注入错误 generation 或 mapping range。

测试只有在正常组通过且对应 negative control 被正确拒绝时，才说明 gate 有效。故障注入开关、预期错误和实际错误都写入结果。

## 8. 产物布局与轮次记录

正式运行产物统一放在仓库根目录下的忽略目录：

```text
.cxl-bi-runs/<iteration-id>/
  iteration.yaml
  baseline/
    <scenario>/<repetition>/result.json
  candidate/
    <scenario>/<repetition>/result.json
  negative-controls/
  compare.json
  decision.md
```

大型平台原始输出可以位于受控 scratch；上述目录只需保存运行路径、命令和最小证据。`result.json` 不得由后续成功运行覆盖。循环不要求制作源码 patch、快照或额外 hash。

`iteration.yaml` 至少填写：

```yaml
id: Ixx-YYYYMMDD-short-name
problem_ids: [Pxx]
baseline: {legofs_head: <sha>, platform_head: <sha>, run_dir: <path>}
candidate: {legofs_head: <sha>, platform_head: <sha>, run_dir: <path>}
source_state: {legofs_status: <text>, platform_status: <text>}
hypothesis: "可证伪的一句话"
primary_metric: "metric/path"
protected_metrics: []
semantics:
  success: visible-or-durable
  visibility_domain: "..."
  persistence_domain: "..."
change_scope: []
non_goals: []
proof_obligations: []
predicted_counter_changes: []
scenarios: []
```

`decision.md` 必须回答：实际修改、所有 gate、统计结果、复杂度变化、是否接受、拒绝/不确定原因、新问题编号和下一轮建议。比较工具的机器输出放在 `compare.json`，人工结论不能替换原始数据。

## 9. 本仓库的 BI submodule 工作流

### 9.1 主机依赖边界

通用且发行版已有的工具/开发库直接用 `apt`，不复制一套 APT sysroot 到仓库。Ubuntu 24.04
上的准备命令为：

```bash
sudo apt install \
  build-essential cmake ninja-build meson pkg-config \
  python3 python3-venv python3-pip python3-setuptools python3-packaging python3-dev \
  gcc-riscv64-linux-gnu g++-riscv64-linux-gnu binutils-riscv64-linux-gnu \
  device-tree-compiler e2fsprogs librdmacm-dev libibverbs-dev \
  libpmem-dev libslirp-dev libcapstone-dev libopenmpi-dev openmpi-bin \
  libglib2.0-dev libpixman-1-dev libspdlog-dev libbpf-dev libelf-dev \
  zlib1g-dev libzstd-dev flex bison libssl-dev bc swig cpio libncurses-dev
```

例外只留给系统仓库没有或版本不满足的工具。当前 QEMU 要求 Meson `>=1.5`，Ubuntu
24.04 提供 1.3.2，因此使用 `uv` 在本仓库准备 `.cxl-bi-tools/uv`，缓存同样放在
`.cxl-bi-tools/uv-cache`；不要再创建本地 sysroot 或交叉编译 wrapper：

```bash
uv venv --python /usr/bin/python3 --seed --system-site-packages .cxl-bi-tools/uv
UV_CACHE_DIR="$PWD/.cxl-bi-tools/uv-cache" \
  uv pip install --python .cxl-bi-tools/uv/bin/python \
  'meson==1.8.1' 'pycotap==1.3.1' packaging
```

Rust/Cargo 由 rustup 管理，安装 `riscv64gc-unknown-linux-musl` target；zsh 的持久路径是
`export PATH="$HOME/.cargo/bin:$PATH"`。`.cxl-bi-tools/` 和 `.cxl-bi-runs/` 都是当前工作目录
内的忽略目录，前者只存专用工具，后者存构建和实验产物。

`libpmem-dev` 和 `libslirp-dev` 不是可有可无的 QEMU 美化功能：前者提供 file-backed
memdev 的 `pmem=on`，后者提供节点 0 到 LegoFS server 的 user-network 端口转发。构建脚本
显式 `--enable-libpmem --enable-slirp`，缺失时必须在 configure 阶段失败，不能等 E2E 启动
才暴露。

本机 IO500 和 x86 syscall-intercept 源码/安装前缀分别放在
`.cxl-bi-tools/io500-isc26`、`.cxl-bi-tools/syscall_intercept` 和
`.cxl-bi-tools/syscall-intercept-install`，不写系统目录；只有发行版依赖通过 `apt` 安装。
构建 intercept 时显式指向该 workspace-local 安装，不能依赖 `/usr/local/lib`：

```bash
LIBSYSCALL_INTERCEPT_LIB_DIR="$PWD/.cxl-bi-tools/syscall-intercept-install/lib" \
  cargo build --release -p badfs-intercept
```

运行器将对应 `.so.0` 链接放在 `target/release` 并只把该目录加入 `LD_LIBRARY_PATH`，因此构建和运行
都不需要把 cxl-bi 专用库安装进系统目录。

### 9.2 初始化固定平台

从 LegoFS 根目录执行：

```bash
git submodule update --init platform/CXLMemSim-riscv
git -C platform/CXLMemSim-riscv submodule update --init
platform/CXLMemSim-riscv/scripts/check-deps.sh
```

不要在根目录使用无边界的 `git submodule update --init --recursive`。BI superrepo 本身已声明所需组件；未来被测 LegoFS commit 也包含平台 gitlink，递归初始化会拉入实验不需要的下一层平台。

原始证明平台为 `bfc9d15ee48413d521b37232dbeab74118331b9a`。原命名分支已经删除，但该 commit 仍由远端 PR ref 保留，作为 P0 历史锚点。当前 platform 工作树在它之上移除了嵌套 LegoFS，后续平台改动直接保留在这个本地 submodule 中。

### 9.3 LegoFS 只有一个源码目录

平台不再包含 `components/legofs`。Legofs Type-3 build script 固定把平台的 `../..` 解析为 LegoFS 根目录，也就是当前父仓库；不存在只修改第二份 LegoFS checkout、却没有修改本仓库的路径。

platform 自带的 build record 只用于指出父仓库路径、开发状态和实际产物；dirty 状态不阻塞
build/run，循环不制作额外 patch、快照或源码内容 hash。Type-3 manifest 只记录产物路径和大小，
run-only 只检查路径、非空、可执行性以及 QEMU 的必要功能；它不把运行绑定到某个源码 HEAD 或
二进制 hash。源码或平台改动后直接增量 build；需要做 B/P0 对照时才使用彼此独立的输出目录。

旧 E2E 中的 LegoFS `a2edd51` 只作为历史结果的源码说明保留，不重新引入嵌套 submodule。

### 9.4 平台修改的本地保留

平台、QEMU、CXLMemSim、Linux 等 component 都允许直接修改未提交工作树并立即验证。阶段性提交有利于之后分享，但不是循环 gate；每次比较只要分别使用新的 build/run 目录，并在 `iteration.yaml` 写下当时的 HEAD、`git status` 和改动目的即可。

## 10. 首批轮次

按以下顺序启动，不一口吃完所有架构变化：

1. **I0a：intercept 后处置/评测可信链。** 单一父仓库 LegoFS、strict path/fd ownership、rank/thread census、逐 IO500 phase 与统一 counter schema。它检查 hook 之后的 handled/rejected/forward 结果，不再造一层 syscall interception。
2. **I0b：2C1S runner。** 三 endpoint、唯一 host ID、五个 2C1S case、cleanup 与 negative controls；不改 LegoFS 热路径。
3. **I1：semantic write scheduler。** 针对 P19，引入稳定 op-id 的 per-range-shard owner queue/completion；区分 semantic conflict interval 与 backing extent，消除 blocking write 的忙重试和 false-conflict `EAGAIN`。
4. **I2：V/D 与 sync。** 普通 write visible-success，`fsync/fdatasync/sync/syncfs` 推进 captured durable target；主指标为 write barrier/op 与 fsync batch。
5. **I3：namespace/lifetime。** create/rename/unlink transaction commit、跨 shard rename、open-unlink 与 truncate epoch。
6. **I4：proof/performance 分离。** async trace、append/group commit state、production payload checksum 为 0、read-exclusive 只用于 proof。
7. **I5：batched write command。** 保持语义不变，正常 write 收敛为一次 batch submission/completion，并消除 per-I/O mapping。

I0 是测量系统的校准，不追求应用加速。I1 之后每轮都必须同时跑 1C1S 和 2C1S；涉及多 server
路径时必须再跑 2C2S。具体后续顺序由上一轮证据决定，而不是预先锁死完整路线图。

当前进度：I0a/I0b 已完成；I01--I08 依次关闭 busy retry、production payload checksum、read slice
放大、write RPC 融合、full-state rewrite、冗余 write barrier、fresh extent 清零和 immediate read
validate。I09 用 IO500 ISC26 v2 的 13 个 phase 完成真实 syscall census，并补齐 durable-write profile
下的 `sync/syncfs`；I10 删除单调 `direct_mapped` guard 的重复 read-side barrier，四个读 phase 的三次
中位数提高 45.78%--49.75%。I11 增加可重建的 64 B coherent publication descriptor、bounded two-hit
admission 和 mapping cache；同一 binary 七组消融中，acquire RPC/read 从 1.0 降至 0.004836，IOR hard
read 与 rnd4K score 分别提高 136.95% 和 7791.44%，所有 phase score 的负变化中位数不超过 3%。
I12 将 runner 扩到 extended 22 phase 并删除非权威 trace 的逐事件 fsync。I13 曾把不超过 4 KiB 的
I/O 收敛为一次 server-owned Blob RPC，并删除 lifecycle close 的重复确认 RTT。I14 根据后续实测否决
两套 payload path，统一为 owner-private DAX arena + grouped commit；完成 trusted unmap 后的 generation
回收、线性 state delta、page-aligned persist coalescing 和 1C1S/2C1S/2C2S gate。最终默认为 32 个
write slots 与 2048 个 read-cache entries。I18 将 QEMU CBO writeback 改成有界异步 4-worker；I19 将
逐-range read grant 收敛为每 POSIX read 一次；I20 用 16 KiB 通用 medium class 和 exact-delta merge
继续减少 mapping、arena refill 与 durable state 工作量。I20 相对 I19 的 10-client IOR-hard write/read
中位时间分别下降 18.57%/21.75%。I21 再用 bounded immutable file snapshot 删除 per-POSIX-read TCP
RTT：acquire RPC 从 160 降到 10，619 个 demand DAX mapping 和 server trusted-read 计数保持一致；相对
I20 的 write/read 中位时间下降 5.78%/30.35%。全部 strict correctness gate 通过。

随后完成 QEMU direct RAM mapping、BI/TLB revoke ordering 和 host-scoped persistence，并在 giga2 上
完成 IOR-easy 五拓扑三轮前后测。phase counter 又定位并删除了 RISC-V CBO permission probe 产生的
伪 GETS；把 hardware control grant 从 4 KiB 调整到 64 KiB 后，1C1S--10C2S 的 write/read 中位时间
相对 4 KiB direct-map 全部缩短 2.721--6.648x，15/15 轮完整性与协议门禁通过。该结果只在
IOR-easy 阶段接纳。I37 随后完成 IOR-hard 五拓扑：owner-private 16 KiB physical extents 避免了共享
logical file 的 writable cacheline false sharing，64 KiB hardware grant 未产生 payload invalidation storm；
64-slot arena refill 配合 32 MiB byte cap 后，1C1S/2C1S write 中位时间降低 27.0%/16.7%，同时保持
IOR-easy 的 1 MiB extent 为 32 slots。该结果将 64 KiB grant 扩展接纳到 IOR-hard。I38 随后直接复用
arena slot 的 durable op-id 作为 final write identity，五拓扑 op-id grant RPC 全部归零，state append
从 `5/8/20/34/72` 降至 `4/7/15/24/52`，三轮 write 中位时间均未退化。压力运行同时暴露出 QEMU
progress thread 跨线程直接 flush vCPU TLB 的 MTTCG race；I39 将 flush 同步投递到目标 vCPU，QEMU
focused tests 29/29、hard 15/15 和 easy 5/5 通过。聚合测量表明 10C2S easy 每 client 的 1,538 次
invalidation 仅耗时 1.51--1.97 ms，因此拒绝增加无收益的 TLB batching。random-4K 和 metadata
workload 门禁仍未完成。

这些结果都是 file-backed INVALID 诊断，硬件与正式 IO500 结论仍待验证。当前下一轮从剩余 component
timing 选择可重复主项：优先检查 arena acquire/commit RTT 和多 server speculative extent amplification，
再进入 random-4K、MDTest/find、V/D group commit 和 packed DAX small-object segment。详见
[`iterations/I09-io500-interface-baseline.md`](iterations/I09-io500-interface-baseline.md) 与
[`iterations/I10-monotonic-direct-map-persist.md`](iterations/I10-monotonic-direct-map-persist.md)、
[`iterations/I11-coherent-publication-read-cache.md`](iterations/I11-coherent-publication-read-cache.md)、
[`iterations/I12-io500-extended-coverage-and-trace.md`](iterations/I12-io500-extended-coverage-and-trace.md)、
[`iterations/I13-small-range-rpc-reuse-close.md`](iterations/I13-small-range-rpc-reuse-close.md) 和
[`iterations/I14-unified-dax-arena-reclaim-multiserver.md`](iterations/I14-unified-dax-arena-reclaim-multiserver.md)、
[`iterations/I19-batched-direct-read-grants.md`](iterations/I19-batched-direct-read-grants.md) 和
[`iterations/I20-medium-range-exact-delta.md`](iterations/I20-medium-range-exact-delta.md)、
[`iterations/I21-file-read-snapshot.md`](iterations/I21-file-read-snapshot.md)、
[`iterations/I37-ior-hard-range-arena.md`](iterations/I37-ior-hard-range-arena.md)、
[`iterations/I38-arena-operation-identity.md`](iterations/I38-arena-operation-identity.md)、
[`iterations/I39-qemu-tcg-invalidation-rendezvous.md`](iterations/I39-qemu-tcg-invalidation-rendezvous.md)、
[`../perf/ior-easy-qemu-direct-ram.md`](../perf/ior-easy-qemu-direct-ram.md) 和
[`../perf/ior-easy-cbo-range-grant.md`](../perf/ior-easy-cbo-range-grant.md)、
[`../perf/ior-hard-range-and-arena.md`](../perf/ior-hard-range-and-arena.md)、
[`../perf/ior-hard-arena-opid.md`](../perf/ior-hard-arena-opid.md) 和
[`../perf/qemu-direct-invalidation-stability.md`](../perf/qemu-direct-invalidation-stability.md)。

## 11. 一轮完成定义

只有同时满足以下条件，才能写 `ACCEPTED`：

- 本轮源码状态、构建目录和运行目录已标记，baseline/candidate 没有混用 binary；
- 正常组和对应 negative controls 均按预期通过/失败；
- coherence 与声明的 persistency contract 全部通过；
- 1C1S、2C1S 必选矩阵完成；涉及多 server 时 2C2S 也完成，且无残留进程或共享对象；
- baseline/candidate 样本和统计比较齐全；
- primary/protected/复杂度条件满足；
- `decision.md` 记录结论、新问题和下一轮入口；
- 接受的修改已经保留在当前 LegoFS/platform 工作树中，可直接进入下一轮。

否则本轮必须保持 `REJECTED`、`SPLIT` 或 `INCONCLUSIVE`，基线不动。
