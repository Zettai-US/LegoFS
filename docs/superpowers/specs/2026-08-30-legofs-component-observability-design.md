# LegoFS 组件级性能观测设计

状态：设计已确认，待实施计划

日期：2026-08-30

## 1. 目的

LegoFS 当前性能很差，但现有计数无法闭合一次 syscall 的关键路径，也无法判断慢点属于 client 语义、CXL SQ/CQ、authority progress、metadata、lifecycle、arena 还是 persistence。直接继续修改协议或状态机，会同时改变多个变量，无法证明收益来自哪里。

本设计建立一套长期稳定的**组件观测契约**：在不改变现有控制流、文件系统语义、CXL serving ABI 和硬件模型的前提下，为各个可独立优化的责任域提供低开销、可关联、可闭合的计时与工作量指标。取得可信基线后，后续轮次才选择一个组件和一个 IO500 operation family 做独立优化。

本设计补充现有 CXL shared-region serving transport 设计与实施计划，不替代其中的正确性、CXL-only serving、V/D、recovery 或 IO500 门禁。

## 2. 当前证据与问题

最新可用的 `2C1S` QEMU+CXL BI tiny 产物
`vendored-syscall-intercept-fixed-manifest-2c1s-tiny-r114` 显示：

| 指标 | 聚合值 | 解释 |
|---|---:|---|
| client rank wall | 786.330 s | 两个 rank wall 的总和 |
| client timed intervals | 223.534 s | 仅覆盖 28.43%，且部分区间嵌套 |
| CXL calls | 2,873 | client 聚合调用数 |
| SQ publish | 54.900 s | 平均 19.1 ms/call |
| client CQ wait | 404.567 s | 平均 140.8 ms/call |
| authority queue/backend/CQ publish | 83.752 s | 平均 29.1 ms/call |
| CQ wait 与 authority 已计时部分之差 | 320.815 s | 平均 111.7 ms/call，当前不能定位 |
| write-arena acquire | 35.127 s | 其中 backend reserve 为 34.578 s，约 98.4% |

这些数值足以证明路径很慢，却不足以证明根因。具体缺陷包括：

- `sq_credit_wait_ns` 当前没有在真实等待位置更新，零值没有诊断意义；
- authority 的 queue timer 在 SQE 已被观察后才开始，未覆盖 SQ residence；
- `dispatcher_backend_ns` 同时包含 decode、dispatch、锁、语义、持久化和 encode；
- client、server 和 persistence counters 分散在不同 schema 中；
- nested duration 被并列展示，不能组成可靠的 100% 时间百分比；
- 没有 per-operation percentile、queue depth、lock wait/hold、batch size 和 calls/records/barriers per syscall；
- host `perf`、QEMU vCPU 和 CXLMemSim CPU 证据没有与 LegoFS 组件相关联。

因此，本轮先建立可信观测，不从这些不完整计数直接推导协议改造。

## 3. 范围

### 3.1 本轮包含

- 统一、版本化的组件观测 schema；
- per-process、local-DRAM 的 aggregate counters 和 histograms；
- 有界、可选的 sampled flight recorder；
- client/server request 因果关联和 syscall 关键路径账本；
- 对现有状态转换的被动观察与离线重建；
- IO500 operation-family × component 矩阵；
- 可选 host `perf` 与 `/proc` 采样；
- 每个增量对应的真实 `2C1S` QEMU+CXL tiny 门禁；
- 取得基线后使用的单组件优化闭环。

首轮重点分析 `create/stat/unlink/readdir` 及其 IO500 调用闭包，但 transport、arena 和 persistence 必须端到端纳入，否则无法判断 metadata bench 的时间究竟花在哪一层。

### 3.2 本轮不包含

- 不提取或替换 `NamespacePath`；
- 不新增 `NamespaceEngine`、execution planner 或 effect executor；
- 不重写任何 metadata、lifecycle、transaction、V/D 或 recovery 状态机；
- 不改变锁粒度、polling 策略、batching、publication 或 persistence 行为；
- 不增加或修改 SQE/CQE 字段、opcode 或 CXL region layout；
- 不修改 QEMU、CXLMemSim 或硬件能力模型；
- 不新增 TCP serving，也不恢复任何 post-ready TCP fallback；
- 不以 IO500 文件名、路径模式或固定对象大小触发特殊逻辑；
- 不在本轮宣称任何组件已经优化。

观测报告如果证明物理组件边界需要调整，后续为该优化单独写设计；本轮不能预先借观测之名重构业务控制流。

## 4. 不可违反的观测约束

1. Probe 不得改变业务分支、返回值、errno、锁顺序、重试、调度、publication、durability 或 recovery 决策。
2. 初始化完成后，热路径不得因观测进行堆分配、文件 I/O、日志输出、RPC 或阻塞等待。
3. 观测数据只写本机 DRAM；不得写 CXL region，也不得为了诊断额外读取 metadata、root、marker、payload 或 provider state。
4. 不计算新的 payload checksum，不格式化路径字符串；只复用当前路径已经取得的标量和 identity。
5. 观测 buffer 满或 exporter 失败不能导致 filesystem syscall 失败。运行继续，但产物必须标记观测无效。
6. `request_id` 与 `op_id` 保持现有语义，不能为了 tracing 合并。
7. 观测关闭和开启使用同一业务二进制；模式在进程启动时固定，运行中不热切换。
8. 任何观测性能结论只适用于相同 QEMU/CXLMemSim 配置的相对比较，不代表真实 CXL 硬件绝对性能。

## 5. 组件观测契约

组件 ID 是稳定的测量边界，不要求当前源文件立即按此拆分。增加组件需要 schema minor bump；改变既有组件含义需要 major bump。

| 组件 | 观测边界 | 必须指标 |
|---|---|---|
| `SyscallIntercept` | intercept hook 进入到交给 client 或 kernel | syscall 类型、handled/rejected/forward、参数复制、errno、duration |
| `ClientSemantics` | `LegofsClient` 操作入口到语义结果 | path steps、FD/OFD、cache、logical sub-ops、CXL calls/op |
| `DirectMetadataRead` | read admission 到联合验证结束 | hit/retry/fallback、roots/markers、bytes、duration |
| `CxlClientTransport` | encode、SQ reserve/publish、CQ observe、decode | gate/credit/publish/wait、poll/sleep、queue depth、bytes |
| `AuthorityProgress` | SQ observation 到 CQ publication | scan、admission、scheduler wait、active work、CQ publication |
| `DispatcherCodec` | request decode、opcode dispatch、reply encode | decode/dispatch/encode duration、payload bytes |
| `NamespaceMetadata` | metadata lookup/mutation 内部 | records、copy/clone bytes、shard、fanout、lock wait/hold |
| `LifecycleTransaction` | reserve/stage/commit/publish | stage count、retry、participant、V/D dependency、duration |
| `DataArenaExtent` | arena reserve 到 extent ready | slots、ranges、logical/mapped bytes、dynamic mmap/munmap、reserve/copy duration |
| `Persistence` | enqueue 到 durable completion | queue wait、batch、records/bytes、barriers、provider duration |
| `StartupRecovery` | process start 到 `SERVING` | bootstrap、mapping、replay、gate、lane provisioning |

每个组件都必须分别报告：

```text
exclusive_work_ns
wait_ns
nested_child_ns
calls / objects / bytes
errors / retries / drops
latency histogram
```

异步请求的 service-time 总和可以大于 wall time。报告必须同时给出 per-op latency、并发度和 critical-path share，禁止把并发 service time 直接解释成 wall-time 百分比。

## 6. Identity 与关联

每个进程 snapshot header 包含：

```text
schema_version
run_id
process_role
host/endpoint identity
process incarnation
serving/session generation
observation mode and sampling ratio
clock description and measured read cost
```

每个事件至少可表达：

```text
component_id
root_syscall_family
semantic_operation_family
local syscall trace_id
session_generation
lane identity and lane_generation
request_id
op_id, when present
event/stage/result
timestamp or duration
two event-specific scalar values
```

两个 operation family 必须分开。例如 `openat(O_CREAT)` 的 root syscall family 是 `open`，它在现有实现中产生的 lookup/create/open-set 等子操作分别使用自己的 semantic family。Server 不需要在 wire 上获得 root syscall family；离线工具通过 request identity 从 client 因果表补齐。这样既能按应用 syscall 看关键路径，也能按内部语义动作看放大。

`trace_id` 是 process-local identity，由 thread slot 和 thread-local sequence 组成，不在每个 syscall 上竞争一个全局原子。跨进程唯一性由 `(run_id, process incarnation, trace_id)` 提供。

不修改 SQE。client 在本机保存：

```text
syscall trace_id
  -> [(authority, session_generation, lane_generation, request_id, op_id)]
```

server 使用 SQE 已有 identity 记录事件。离线工具以完整复合键关联，不能只用 `request_id` 或 `op_id`，因为它们在不同 client、lane 和 incarnation 中可以重复。

## 7. 采集模式

### 7.1 `Off`

- 不读时钟，不写 event；
- 只保留一次启动时固定的 mode branch；
- 用于正式性能锚点和观测开销对照。

### 7.2 `Aggregate`

- counts 和 bytes 全量记录；
- duration 按 `trace_id` 的确定性哈希采样，不能按观察到的延迟决定是否采样；
- 每个 worker/thread 使用独立 counter 与 histogram shard；
- histogram 固定布局，在设计范围内相对误差不高于 2%，并显式记录 underflow、overflow 和 sample count；
- 初始化后不获取全局 observer mutex。

基础设施验证通过后，冻结一个采样率用于所有 paired runs。采样率的选择条件是 Aggregate 相对 Off 的 median regression 不超过 3%；样本不足时使用定向 `Sampled` 运行，不能临时更改 candidate 一侧的采样率。

### 7.3 `Sampled`

- 包含 Aggregate 的全部信息；
- 被选中的固定宽度事件写入预分配、per-producer ring；
- event 为 64 bytes，无指针、字符串或可变长度 payload；
- 默认每进程总 arena 上限为 16 MiB，runner 可在启动前调整，但 baseline/candidate 必须相同；
- workload 运行期间不 drain；ring 满只增加 `dropped_events`；
- 任一 drop 不影响 filesystem 正确性，但该 causal trace 标记 `trace_complete=false`，不能通过 95% 闭合门槛。

Sampled 是诊断模式，不用于官方 score 声明。

## 8. 计时与关键路径

### 8.1 时钟

- duration 只能由同一进程的 monotonic clock 计算；
- observer 启动时测量 clock-read p50/p99，并写入 manifest；
- 不能直接相减不同 VM 的原始 monotonic timestamp；
- 跨 VM 只通过 causal identity 比较各自 duration。

client/server 已关联请求的 transport 剩余时间定义为：

```text
transport_handoff_ns
  = client_remote_wait_ns - correlated_server_request_ns
```

若结果为负或超过 parent interval，报告 correlation/clock-accounting error，不能截成零后继续宣称闭合。请求与完成方向的进一步拆分依赖 SQ/CQ poll、sleep、occupancy 计数和具有误差界的校准实验；没有误差界时只报告总 handoff。

Sampled transport 诊断还记录“本次观察请求前，该 lane 最后一次观察为空的时刻”和 client CQ 最后一次观察为空的时刻。二者分别给出 SQ 检测延迟和 CQ 检测延迟的同进程上界，不需要跨 VM 时钟。若前后 diagnostic ping-pong 能建立有界 clock offset，则报告更窄的单向区间；否则只报告这些严格上界和总 handoff，不能用对称 RTT 假设伪造点估计。

### 8.2 闭合账本

client syscall 的互斥账本为：

```text
syscall wall
  = local validation
  + client semantic exclusive work
  + transport remote wait
  + local finalization
  + unaccounted
```

authority request 的互斥账本为：

```text
request service
  = SQ/admission
  + codec
  + semantic exclusive work
  + explicit waits
  + CQ publication
  + unaccounted
```

`unaccounted / parent wall` 必须不高于 5%。Nested intervals 单独标记 `non_additive`，不得再次加入 parent 总和。

## 9. 数据流和状态转换重建

离线工具为每个 sampled syscall 重建因果 DAG：

```text
syscall trace
  |- local component stages
  |- CXL request(s)
  |    `- authority component stages
  `- persistence dependencies
```

并使用全量 work counters 与确定性采样的 duration 生成：

```text
root syscall family x component exclusive time
semantic operation family x component exclusive time
operation family x calls/records/bytes/barriers amplification
```

状态机只观察现有转换。可用事件字段为：

```text
machine_id
existing object/FileId/shard/lane identity
state_before / state_after
generation / sequence
reason / result
op_id / request identity
duration
```

Aggregate 只累计 transition pair 和结果；Sampled 才记录对象级事件。离线分析可报告重复 transition、retry amplification、长驻留状态、SQE/CQE 不平衡、persist backlog 和 generation 异常，但不得在线拒绝或修复业务操作。

为避免改变锁时间，锁内只捕获当前路径已经持有的标量；observer 更新尽量在 guard drop 后执行。不得为了丰富状态图增加 map traversal、CXL load、root/marker validation 或 checksum。

## 10. IO500 归属

LegoFS 只记录通用 root syscall family 和 semantic operation family：

```text
create, mkdir, stat, unlink, rmdir, readdir,
open, close, read, write, fsync, sync, other
```

它不识别 benchmark 名称或路径。IO500 phase 归属由 runner 完成：

- 精确诊断使用只启用目标官方 phase 及必要前置 phase 的配置，产物标记 `not_an_io500_score=true`；
- metadata 首轮至少覆盖 easy/hard write、stat、delete 和 find 所需调用；
- 每个增量仍运行全部现有 `2C1S tiny` phases，以验证整体调用闭包；
- 完整正式 score 使用 `Off`，或者使用已经通过不超过 3% overhead 门禁的固定 Aggregate profile；
- filesystem 内部不得依据 phase 做分支。

每个 phase/operation-family 报告必须包含：

```text
IO500 bandwidth in GiB/s or operation rate in kIOPS
phase wall and useful operations/bytes
ns/op and p50/p95/p99/p99.9
CXL calls/op
records/bytes/barriers/op
component exclusive-time shares
largest three waits
largest three amplification sources
unaccounted share
```

## 11. Runtime 与离线工具

### 11.1 Runtime observer

`legofs-common` 提供无业务依赖的 schema、counter/histogram shard、event encoding 和 snapshot 类型。Client、server、transport、metadata、lifecycle 和 persistence 仅调用 probe API。Observer 不能反向依赖这些业务模块。

现有 `PosixPathStats`、lane timing 和 WAL timing 首轮通过 adapter 汇入统一 schema；在新旧报告通过等价性验证前不删除旧字段。

### 11.2 Offline analyzer

离线 analyzer 读取 client/server snapshots 和 sampled events，输出：

```text
component-summary.json
operation-component-matrix.csv
critical-path.json
state-transitions.json
report.md
```

`report.md` 自动列出数据完整性、组件排名、tail latency、work amplification 和下一轮可证伪候选。它只提供证据和排名，不自动修改源码或选择不满足正确性约束的优化。

### 11.3 导出

Aggregate 使用现有 post-run summary/inspection 生命周期，在 workload 完成后导出。Sampled trace 同样在 benchmark 结束后通过 guest diagnostic/export 路径导出，传输时间不计入 phase。

导出不是 steady-state serving，不能让 filesystem 热路径保留 socket，也不能把 trace 写进 CXL region。Snapshot 必须记录导出前的 pending request/persistence 数和 observation finalization 状态；未 quiescent 的 snapshot 标记不完整。

## 12. Host profiler

Runner 提供可选的 host profiler：

```text
perf stat:
  task-clock, cycles, instructions,
  context-switches, migrations, page-faults,
  cache-references, cache-misses

perf record:
  selected QEMU/CXLMemSim PID/TID sampled stacks
```

同时保存每个 QEMU vCPU/progress thread 与 CXLMemSim 的 `/proc` CPU、I/O、context-switch 和 schedstat delta。`perf record` 只用于定向诊断，不能与未开启 record 的正式样本直接比较。PMU 或权限不可用时记录 `unavailable` 及原因，不能输出伪造的零值。

Host CPU 是 QEMU guest、Linux、LegoFS 和 TCG 的包容性成本，不等于某个 LegoFS component 的 exclusive time。它只通过同一 phase window 和 sampled stacks 与组件报告联合解释。

## 13. 失败处理和报告有效性

Observer 使用 saturating counters，不能 panic。以下任一情况使相关观测报告无效，但不能改变 filesystem 结果：

- schema 不兼容；
- Aggregate shard 缺失或无法 finalise；
- Sampled ring 有 drop，而报告声称 causal trace 完整；
- CXL request 无法以复合 identity 配对；
- stage duration 为负、越过 parent 或重复关闭；
- syscall 或 authority unaccounted share 超过 5%；
- clock backend/read-cost 未记录；
- observation mode、sampling ratio 或 component schema 在 paired run 两侧不同；
- snapshot 时仍有未声明的 active request 或 persistence work。

产物分别声明：

```text
filesystem_valid
io500_validity
observation_valid
causal_trace_complete
performance_comparable
```

不能用 filesystem 正确掩盖观测缺失，也不能因观测缺失把正确的 filesystem syscall 改成失败。

## 14. 逐级实现门禁

每个增量都必须使用真实、独立的两个 client guests 和一个 server guest；同 guest 两个 MPI rank 不算 `2C1S`。

### O1：Schema、Off 与 Aggregate 骨架

- 定义 schema、mode、shards、histograms 和 snapshot；
- 接入现有 counters，不增加细粒度 state event；
- 运行 baseline/Off/Aggregate paired `2C1S tiny`；
- 要求 syscall 结果、errno、namespace/content verifier 与基线一致；
- Off 和冻结后的 Aggregate median regression 均不超过 3%。

### O2：Transport 闭合

- 覆盖 client encode/SQ/CQ/decode、authority SQ observation/admission/CQ 和 dispatcher codec；
- 修正无效或含混的 timing 定义；
- 要求所有 CXL calls 具有匹配 SQE/CQE 和 server identity；
- 将当前 CQ wait 差额归入 server stages 或明确的 `transport_handoff`，不保留匿名空洞；
- 运行 targeted transport probe 和完整 `2C1S tiny`。

### O3：Metadata 组件矩阵

- 覆盖 create/stat/unlink/readdir 的 client、namespace、lifecycle、arena 和 persistence 现有路径；
- 不改变调用次数或状态顺序；
- 运行 metadata 定向 IO500 配置和完整 `2C1S tiny`；
- 输出 operation-family × component time/work 矩阵。

### O4：Sampled causal trace 与状态重建

- 加入固定宽度 event、bounded arena、离线 DAG 和 transition report；
- 使用 synthetic negative traces 验证 analyzer 能拒绝 missing/duplicate/mismatched events；
- 正常目标配置要求 `dropped_events=0`、`trace_complete=true`；
- 运行完整 `2C1S tiny`。

### O5：Host perf 联合报告

- 为每个 QEMU、vCPU/progress thread 和 CXLMemSim 保存独立 scope；
- 证明 profiler 关闭时不产生残留进程或额外采样；
- perf diagnostic 与正式 performance samples 分离；
- 运行完整 `2C1S tiny` 并生成最终 component report。

### O6：首个可信优化基线

只有满足以下条件，才能开始修改组件实现：

- syscall 和 authority 账本的 unaccounted share 均不超过 5%；
- mode、sampling、clock cost、drop 和 schema 完整；
- LegoFS-owned syscall forward 为零；
- post-ready TCP/socket serving 为零；
- SQE/CQE、request correlation 和 active work 全部闭合；
- IO500 completion、预期 validity、内容校验和 verifier 与原基线一致；
- Aggregate 对 Off 的 median regression 不超过 3%；
- QEMU、CXLMemSim、guest topology 和 platform provenance 未改变。

## 15. 后续单组件优化闭环

本设计只定义闭环，不授权具体优化。每一轮必须：

```text
选择一个 operation family
-> 按 critical-path share、tail 和 amplification 选择一个 component
-> 声明一个可证伪假设及预期 counter 变化
-> 只修改该组件内部
-> 单元与定向 correctness tests
-> 相关 IO500 phase diagnostic
-> 完整 2C1S tiny
-> paired performance runs
-> ACCEPTED | REJECTED | INCONCLUSIVE | SPLIT
```

接受条件沿用已确认规则：

```text
rMAD = 1.4826 * MAD / median
primary improvement > max(20%, 2 * rMAD)
protected median regression <= 3%
```

默认最终至少五组 paired samples，但采用 1 pair pilot -> 3 pairs confirmation -> 5 pairs final 的漏斗；
每一级完成后立即分析。噪声过大不再自动增加样本：先检查固定工作量、rank skew、资源闭合、queue/
lock/persistence tail 和多峰；无法解释时标记 `INCONCLUSIVE_RACE` 并停止批量实验。优化的性能判定
使用 `Off` 运行；`Aggregate`/`Sampled` 只用于解释机制，不能因为 probe 开销否决一个在 `Off`
条件下成立的算法收益，也不能用诊断运行冒充 score。观测组件自己的结构性指标必须按假设变化，
同时相关 IO500 fixed-work phase 改善；只把时间转移到 close、sync、background 或另一组件不算优化。

候选先通过 `2C1S`，再扩到 4、6、10 clients。扩展时 queue、lock、barrier 或 tail latency 明显恶化的候选不得成为总基线。

## 16. 测试要求

### 16.1 Unit 和 analyzer tests

- schema encode/decode 与 version rejection；
- component/stage 枚举稳定性；
- histogram count、range、saturation 和 percentile error；
- deterministic sampling；
- per-producer ring bounds 与 overflow；
- compound request identity join；
- nested/exclusive duration reconciliation；
- async overlap 不被错误相加为 wall time；
- synthetic missing exit、duplicate completion、mismatched generation、negative remainder 和 dropped event；
- observer initialization/export failure 不改变模拟 syscall 结果。

### 16.2 Integration tests

- `Off` 不读时钟且不生成 runtime event；
- Aggregate/Sampled 不改变 SQE/CQE encoded bytes；
- 现有 counters 与 adapter 后统一 counters 数量相等；
- client/server 每个 request 的复合 identity 一致；
- lock probe 不扩大业务 guard 生命周期；
- probe 不触发额外 backend/CXL read/write；
- post-run export 不计入 phase window；
- observer failure 只改变 observation validity；
- strict profile 中 TCP、tarpc、Blob、host-filesystem fallback 仍为零。

### 16.3 IO500 tests

每个 O1-O5 增量至少运行一次完整 `2C1S tiny`。O3 及以后额外运行 metadata 定向配置。性能开销和后续优化结论使用 paired runs、median、MAD/rMAD；单次 tiny 只作为 correctness/changed-path gate，不作为稳定性能结论。

## 17. 首份报告必须回答的问题

观测实现完成后的第一份报告必须直接回答：

1. r114 中平均约 111.7 ms/call 的未定位 CQ wait 有多少属于 server service、SQ/CQ 检测上界、其他 transport handoff 和仍未解释时间？
2. `mdtest-create/stat/unlink/readdir` 各自每 syscall 产生多少 CXL calls、authority messages、metadata records、arena reservations 和 persistence barriers？
3. 每类操作的 p50/p95/p99/p99.9 最大贡献组件是什么？
4. 主要问题是单次组件服务慢、同步往返放大、锁/队列串行、persistence barrier，还是 QEMU/TCG 调度成本？
5. 哪一个组件具有最大的可消除 critical-path share，并且修改它不要求同时改变其他组件语义？

没有回答这些问题之前，不开始新的协议或状态机性能改造。
