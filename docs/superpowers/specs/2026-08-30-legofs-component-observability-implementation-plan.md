# LegoFS 组件级性能观测 Implementation Plan

> **For agentic workers:** 按任务顺序执行，并在每个 correctness/IO500
> gate 后停止审查。不得 stage 或 commit；仓库历史由用户控制。

**Goal:** 在不改变 LegoFS 业务控制流、CXL serving ABI、持久化语义和硬件模型的前提下，建立低开销、可关联、可闭合的组件观测，使一次 IO500 syscall 的时间和工作放大能够归属到具体组件，随后才允许选择一个组件做独立优化。

**Architecture:** `legofs-common` 提供只写本机 DRAM 的 process-local observer。`Off` 是零时钟/零事件路径；`Aggregate` 使用预分配的 per-producer counters、固定误差 histogram 和请求 multiset digest；`Sampled` 再写 64-byte bounded events。Client 与 authority 不改 wire，通过现有复合 request identity 离线关联。Guest 在 workload 结束后导出 mmap arena，host analyzer 重建 syscall/request 账本、component matrix 和 sampled causal DAG。

**Tech Stack:** Rust 2018/2021、固定宽度 little-endian binary schema、`libc::mmap`、LD_PRELOAD syscall intercept、Python 3 analyzer、QEMU RISC-V CXL Type-3/BI、CXLMemSim、MPI/IO500、Linux `/proc` 与可选 `perf`。

**Spec:** `components/legofs/docs/superpowers/specs/2026-08-30-legofs-component-observability-design.md`

日期：2026-08-30

状态：待实施；本文件不记录虚构的完成项。

## Global Constraints

1. 本计划 O1--O5 只做观测。不得顺手修改 metadata/lifecycle/transaction 状态机、锁粒度、轮询策略、batching、V/D、publication、checkpoint、persistence 或 recovery 行为。
2. 不修改 `ServingSqe`、`ServingCqe`、opcode、CXL shared-region layout、QEMU、CXLMemSim 或任何硬件能力模型。尤其不得以“计时需要”为由增加 CXL telemetry 区域。
3. 观测只使用 guest 本机 `/tmp` tmpfs 中的预分配 mmap 文件。初始化完成后热路径不得分配、做文件 I/O、格式化字符串、记录路径、发 RPC、阻塞或写日志。
4. `Off` 不读时钟、不创建 arena、不写 event。所有模式使用同一业务二进制，启动后不得热切换 mode 或 sampling profile。
5. Observer failure、arena overflow 或 exporter failure只令 `observation_valid=false`；不得改变 filesystem 返回值、errno、重试、锁顺序或 IO500 completion。
6. `request_id` 与 `op_id` 保持现有语义。Client/server 关联键必须是 `(run_id, process/session incarnation, authority_id, lane_id, session_generation, lane_generation, request_id, op_id)`；不得只用其中一个 ID。
7. 业务 serving 继续要求 post-ready TCP/tarpc/fallback 为零。Guest post-run console 导出不属于 serving，但必须在 phase window 结束后发生。
8. 所有重型 Rust 构建、payload rebuild、QEMU 和 IO500 运行只在 `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv` 执行。Local workspace 是唯一维护副本；使用 `scripts/sync_legofs_to_vlm_server.sh` 增量同步，远端不做源码备份。
9. 每个 O1--O5 主任务至少通过一次真实、独立两个 client guest 加一个 server guest 的完整 `2C1S tiny`。同一 guest 的两个 rank 不算 2C1S。O3 以后另跑 `metadata-smoke`。
10. 每个任务结束只运行 `git diff --check` 与 `git status --short` 并停在 review checkpoint；未经用户明确授权不得提交。
11. 单次 tiny 只作 changed-path/correctness gate。优化性能使用最小相关 fixed-work stage，并按一对 pilot、三对 confirmation、五对 final 漏斗推进；每一级立即分析。primary 的 paired median improvement 必须 `>20%` 且大于 paired log-ratio 的两倍 robust scatter，protected paired median regression 必须 `<=3%`。固定工作量下高方差、效果换符号、rank skew 或 queue/lock/persistence 多峰标记 `INCONCLUSIVE_RACE`，停止扩样本并用 `Aggregate`/`Sampled`/perf 定位；不得靠继续加样本平均掉竞态。`Aggregate`/`Sampled` 运行只解释机制，不进入优化 score 判定。
12. 报告中的带宽统一使用 GiB/s，metadata rate 统一使用 kIOPS，同时保留 elapsed、operations/bytes 和 ns/op；不得只输出 B/s 或只输出延迟。
13. O2--O5 每增加一组probe都要重新做至少五组 Off/Aggregate paired samples；累计Aggregate对同一业务二进制Off的protected median regression必须继续`<=3%`。O1通过不能替后续新增probe豁免开销门禁。

---

## 1. 固定实现边界

### 1.1 源码落点

| 责任 | 文件 |
|---|---|
| observer schema/runtime/arena | `components/legofs/legofs-common/src/observation/{mod.rs,schema.rs,histogram.rs,arena.rs,runtime.rs}` |
| common tests | `components/legofs/legofs-common/tests/observation.rs` |
| syscall root 与 client semantics | `components/legofs/legofs-intercept/src/lib.rs`, `components/legofs/legofs-client/src/lib.rs` |
| client CXL transport | `components/legofs/legofs-client/src/cxl_serving.rs` |
| authority progress | `components/legofs/legofs-server/src/cxl_serving.rs` |
| dispatcher codec/semantic mapping | `components/legofs/legofs-server/src/dispatcher.rs`, `components/legofs/legofs-common/src/fs_ops.rs` |
| namespace metadata | `components/legofs/legofs-common/src/metadata/metadata_storage.rs` |
| lifecycle/arena state | `components/legofs/legofs-common/src/lifecycle.rs` |
| WAL/persistence | `components/legofs/legofs-common/src/persistence.rs`, `components/legofs/legofs-common/src/range_persist.rs` |
| server observer construction | `components/legofs/legofs-server/src/lib.rs`, `components/legofs/legofs-server/src/rpc.rs` |
| binary decode/analyze/compare | `scripts/legofs_observe.py` |
| runner/export/profiler | `scripts/legofs_io500.py`, `run-legofs-io500.sh`, `guest/legofs_io500_init.sh`, `guest/legofs_io500_rank.sh` |
| host contract tests | `tests/test_legofs_io500_runtime.py`, `tests/test_legofs_evidence.py` |

不得新建第二个 filesystem entry path、第二套 metadata engine 或独立 benchmark-only server。

### 1.2 稳定 schema

`schema.rs` 固定下列 ID；枚举已有值以后不得重排：

```rust
#[repr(u16)]
pub enum ComponentId {
    SyscallIntercept = 1,
    ClientSemantics = 2,
    DirectMetadataRead = 3,
    CxlClientTransport = 4,
    AuthorityProgress = 5,
    DispatcherCodec = 6,
    NamespaceMetadata = 7,
    LifecycleTransaction = 8,
    DataArenaExtent = 9,
    Persistence = 10,
    StartupRecovery = 11,
}

#[repr(u16)]
pub enum RootSyscallFamily {
    Create = 1, Mkdir = 2, Stat = 3, Unlink = 4, Rmdir = 5,
    Readdir = 6, Open = 7, Close = 8, Read = 9, Write = 10,
    Fsync = 11, Sync = 12, Rename = 13, Other = 14,
}

#[repr(u16)]
pub enum SemanticOperationFamily {
    Create = 1, Mkdir = 2, Stat = 3, Unlink = 4, Rmdir = 5,
    Readdir = 6, Open = 7, Close = 8, Read = 9, Write = 10,
    Fsync = 11, Sync = 12, Rename = 13, Other = 14,
}

#[repr(u8)]
pub enum ObservationKind {
    Parent = 1, ExclusiveWork = 2, Wait = 3, Counter = 4,
    Transition = 5, RequestLink = 6,
}

#[repr(u8)]
pub enum ObservationMode { Off = 0, Aggregate = 1, Sampled = 2 }

#[repr(u8)]
pub enum ProcessRole { ClientRank = 1, Server = 2, DiagnosticClient = 3 }

#[repr(u8)]
pub enum ObservationResult {
    Success = 0, Error = 1, Retry = 2, Dropped = 3, Cancelled = 4,
}

#[repr(u8)]
pub enum RequestEdge { Submit = 1, Observe = 2, Publish = 3, Consume = 4 }
```

`StageId` 是全局稳定 `u16`，至少覆盖下列现有阶段，不得使用自由字符串：

```text
hook_to_client, result_translate,
local_validation, namespace_resolution, fd_ofd, local_finalization,
read_admission, root_load, marker_load, payload_read, revalidate,
encode, call_gate_wait, sq_credit_observe, sq_publish,
cq_active_poll, cq_sleep, cq_detection_bound, decode,
lane_scan, sq_detection_bound, admission, scheduler_wait,
active_dispatch, cqe_publish,
dispatcher_decode, dispatcher_route, dispatcher_encode,
metadata_lookup, metadata_mutation, metadata_lock_wait,
metadata_lock_hold, metadata_record_copy,
lifecycle_reserve, lifecycle_stage, lifecycle_commit,
lifecycle_publish, dependency_wait,
arena_lock_wait, arena_state_clone, arena_plan, arena_backend_reserve,
arena_state_build, arena_validate, arena_install, arena_state_persist,
persistence_enqueue, persistence_queue_wait, persistence_batch,
persistence_provider, persistence_barrier,
startup_bootstrap, startup_mapping, startup_authority_open,
startup_namespace_recovery, startup_control_open,
startup_listener_ready, startup_lane_provision
```

Sampled event 必须正好 64 bytes：

```rust
#[repr(C)]
pub struct ObservationEvent {
    pub timestamp_ns: u64,
    pub trace_id: u64,
    pub request_id: u64,
    pub op_id: u64,
    pub value0: u64,
    pub value1: u64,
    pub identity_index: u32,
    pub component: u16,
    pub stage: u16,
    pub root: u16,
    pub semantic: u16,
    pub kind: u8,
    pub result: u8,
    pub flags: u16,
}

const _: () = assert!(std::mem::size_of::<ObservationEvent>() == 64);
```

`identity_index` 指向 arena 初始化/注册阶段写入的固定 identity table；table record 保存 authority/lane/session/lane generation，event 不重复保存。Transition event 使用 `value0=object identity`、`value1=generation/sequence`、`flags=state_before|state_after<<8`，不格式化对象名。

### 1.3 Runtime API

对业务层只暴露以下有界 API；scope 自持有 handle，允许跨 `await`，不借用栈对象：

```rust
pub struct ProcessIdentity {
    pub role: ProcessRole,
    pub endpoint_id: u32,
    pub pid: u32,
    pub exec_incarnation: u64,
    pub serving_generation: u64,
    pub mpi_rank: Option<u32>,
}

pub struct ObservationConfig {
    pub mode: ObservationMode,
    pub sample_shift: u8,
    pub arena_bytes: usize,
    pub producer_slots: u16,
    pub run_id: String,
    pub directory: std::path::PathBuf,
    pub identity: ProcessIdentity,
    pub workload_endpoint_mask: u64,
}

pub struct RequestIdentity {
    pub peer_process_id: u32,
    pub authority_id: u32,
    pub lane_id: u32,
    pub peer_exec_incarnation: u64,
    pub session_generation: u64,
    pub lane_generation: u64,
    pub request_id: u64,
    pub op_id: u64,
}

#[derive(Clone, Copy)]
pub struct ObservationContext {
    pub trace_id: u64,
    pub root: RootSyscallFamily,
    pub semantic: SemanticOperationFamily,
    pub duration_sampled: bool,
}

#[derive(Clone, Copy)]
pub struct ObservationKey {
    pub component: ComponentId,
    pub stage: StageId,
    pub kind: ObservationKind,
}

#[derive(Clone, Default)]
pub struct ObserverHandle {
    inner: Option<std::sync::Arc<ObserverInner>>,
}

impl ObserverHandle {
    pub fn off() -> Self;
    pub fn initialize(config: ObservationConfig) -> Self;
    pub fn initialize_from_env(identity: ProcessIdentity) -> Self;
    pub fn begin_root(&self, root: RootSyscallFamily) -> ObservationContext;
    pub fn scope(&self, context: ObservationContext, key: ObservationKey)
        -> ObservationScope;
    pub fn record(&self, context: ObservationContext, key: ObservationKey,
                  result: ObservationResult, value0: u64, value1: u64);
    pub fn record_duration(&self, context: ObservationContext,
                           key: ObservationKey, result: ObservationResult,
                           duration_ns: u64, objects: u64, bytes: u64);
    pub fn record_request(&self, context: ObservationContext,
                          identity: RequestIdentity, edge: RequestEdge);
    pub fn status(&self) -> ObservationStatus;
}

impl ObservationScope {
    pub fn finish(self, result: ObservationResult,
                  objects: u64, bytes: u64) -> u64;
}
```

`ObservationScope::Drop` 只处理未显式关闭：减少 active scope 并增加 `abandoned_scopes`；不得 panic。`Off` scope 不调用 `clock_gettime`。Server request 使用自己的 process-local trace；跨进程只靠 `RequestIdentity` 关联，不假设两个 VM 的 monotonic clock 可相减。

`ObservationConfig` 中的`String/PathBuf`只在初始化使用；校验后转成固定header字段与数值hash并释放，steady-state `ObserverInner`不得持有会在probe中扩容的字符串或map。

`ObservationStatus` 至少包含 requested/effective mode、schema、clock backend/cost、arena path/bytes、producer/identity/event overflow、histogram saturation、active scopes/requests/persistence、initialization/export error和validity reason；它可序列化，但热路径不序列化。

Arena header同时记录初始化时背靠背读取的`CLOCK_REALTIME`与`CLOCK_MONOTONIC` anchor及测得读取跨度。Duration仍只用同进程monotonic clock；realtime anchor只供offline把IO500 phase window投影到本地monotonic轴，并携带显式误差界。

`Parent` scope只提供wall/histogram并标记`non_additive`；只有明确的`ExclusiveWork`与`Wait`进入Aggregate可加总账本。Runtime不维护隐式async栈。O4用sampled Begin/End interval union计算`nested_child_ns`和parent exclusive，并与Aggregate显式子stage对账。

### 1.4 Arena 与 histogram 固定预算

- binary magic：`LEGOFSO1`；schema：major `1`、minor `0`；所有字段 little-endian；非 little-endian target 令 observer 初始化无效但不影响 filesystem。
- `LEGOFS_OBSERVATION_DIR` 初始化时必须以`statfs`证明是`TMPFS_MAGIC`或`RAMFS_MAGIC`，且文件必须`O_NOFOLLOW|O_CREAT|O_EXCL`、regular、link count 1。否则observer无效并禁用；不得落到server state disk或CXL region。
- `Off`：0-byte、无 mmap。
- `Aggregate`：默认 12 MiB。
- `Sampled`：默认总计 16 MiB，不另外分配 event heap。
- 默认最多 8 个 producer slots；每个 OS thread 首次使用时一次原子领取，之后 TLS 直接定位。slot 不回收；超出时增加 `producer_overflow` 并使观测无效，绝不退化到共享 mutex。
- Producer slot所有权属于OS thread而不是async task。跨`await`的scope在begin和finish各写当前thread的SPSC shard，二者可不同；offline依靠trace ID配对。Scope不得携带begin thread的可写slot跨线程，避免两个worker并发写同一shard。
- histogram 使用 576 个 logarithmic `u16` saturating bins，`gamma=(1.02/0.98)`，范围从 100 ns 覆盖到至少 600 s；显式保存 underflow、overflow、saturated 和 sample count。桶代表值的相对误差不得超过 2%。
- 预留 384 个稳定 metric slots：component×root、component×semantic 和明确的 stage metrics。不得在热路径 hash map insert。
- Sampled 剩余空间按 producer 等分为 SPSC rings；每个 producer 只写自己的 ring。满后只增加 drop/invalid 标志。
- arena 文件名固定为 `observation-v1-<run-id>-<role>-<endpoint>-<pid>.bin`；`run-id/role` 由 parser 限制字符集，不能拼接任意路径。
- Aggregate metric bank 分成 `workload`、`diagnostic`、`startup`。只有workload bank使用完整384-slot histograms；diagnostic只保留compact counts/digests，startup只保留固定StartupRecovery stages。Client rank process只进入workload；server的真实rank lane进入workload，preflight/exporter/inspector lane进入diagnostic。详细IO500矩阵只消费workload bank。
- Authority idle loop不得在每次empty scan读取时钟或写event。Aggregate只做producer-local count，并每1024个empty rounds保留一次known-empty timestamp；manifest记录stride。该较早timestamp仍给出保守检测上界，但不能冒充精确单向延迟。

Aggregate 不保存无界逐请求表。每个 request edge 同时更新：

```rust
pub struct RequestMultisetDigest {
    pub count: u64,
    pub xor: [u64; 2],
    pub sum: [u64; 2],
}
```

两个digest lane使用不同固定seed混合完整复合request identity，不读payload。Offline要求submit/observe/publish/consume四个multiset的count/xor/sum一致；这是有明确碰撞界的aggregate证据，不冒充数学上的逐项证明。Sampled shift 0 gate再验证逐请求join。

### 1.5 启动配置与导出

Runner 固定支持：

```text
--observation-mode default|off|aggregate|sampled
--observation-sample-shift N
--observation-arena-mib N
--observation-profile-manifest PATH
--host-profiler off|stat|record
```

Guest 转换成：

```text
LEGOFS_OBSERVATION_MODE
LEGOFS_OBSERVATION_SAMPLE_SHIFT
LEGOFS_OBSERVATION_ARENA_BYTES
LEGOFS_OBSERVATION_RUN_ID
LEGOFS_OBSERVATION_DIR=/tmp/legofs-observation
LEGOFS_OBSERVATION_WORKLOAD_ENDPOINTS=0,1,...,N-1
```

`default` 不设置 mode 环境变量，用于证明默认路径等价于 Off。`--observation-profile-manifest` 与手写mode/shift/arena参数互斥，并从 `target/results/legofs-io500/observation-profiles/o1-aggregate-v1.json` 读取冻结值。Post-run `LEGOFS_DUMP_OBSERVATION` 使用 guest BusyBox `base64` 和 `sha256sum` 输出 bounded arena；host 验证marker、长度、digest、header和process identity后保存到result bundle。Runner必须在MPI完成、rank lane clean release完成后先导出observation，再发起lifecycle inspector等诊断请求；导出不计入elapsed。

Phase归属由host analyzer完成：解析现有IO500 `result.txt` 的`t_start/t_delta/t_end`，结合rank observer的realtime↔monotonic anchor和runner已有guest clock-sync误差界。Server event不比较跨VM timestamp，而是继承已关联client request的phase。落在边界误差区间内的event标为`phase_ambiguous`并排除精确phase百分比；不得强行归类。完整tiny用于调用闭包，精确诊断优先使用目标operation占主导的`metadata-smoke`和semantic family矩阵。

---

## Task 0：冻结当前 pre-observation correctness anchor

**目的：** 在修改任何源码前保存同一远端平台上的当前真实调用闭包，防止以后把 observer 引入的正确性变化误认为旧问题。它不是新的性能基线，也不宣称 r114 已经可比较。

**Files:** 不修改源码；产物只写远端 `target/results/legofs-io500/`。

- [ ] 在 local 记录工作树，不清理、不 stash、不 checkout：

  ```bash
  git status --short
  git -C components/legofs status --short
  ```

- [ ] 同步当前源码，但不重建平台；在远端验证现有 manifest 和 payload：

  ```bash
  ./scripts/sync_legofs_to_vlm_server.sh
  ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv && \
    ./run-legofs-io500.sh --run-only --stage tiny --server-count 1 \
      --client-count 2 --serving-transport cxl --timeout 7200 \
      --result-label obs-o0-prechange-2c1s-tiny-r1'
  ```

  Expected: every configured tiny phase completes; expected tiny invalidity classification is preserved; RISC-V verifier classification, content/namespace validation, zero LegoFS-owned forward and zero post-ready TCP/tarpc/fallback all pass. Timeout is failure, never score 0。

- [ ] 保存 `result.json`、`result.txt`、client/server logs、manifest digest 和以下 anchor 值：各 phase GiB/s/kIOPS、elapsed、rank wall、CXL calls、SQ publish、CQ wait、authority timing、arena acquire 与 persistence barriers。

- [ ] 若 anchor 不能完成，停止本计划并修复现有 correctness；不得用 observer 工作掩盖 pre-existing failure。

- [ ] Review checkpoint：只报告产物路径和失败/通过状态，不提交。

---

## Task 1（O1）：实现 schema、Off/Aggregate、syscall 根和 post-run 导出

**Files:**

- Create: `components/legofs/legofs-common/src/observation/mod.rs`
- Create: `components/legofs/legofs-common/src/observation/schema.rs`
- Create: `components/legofs/legofs-common/src/observation/histogram.rs`
- Create: `components/legofs/legofs-common/src/observation/arena.rs`
- Create: `components/legofs/legofs-common/src/observation/runtime.rs`
- Create: `components/legofs/legofs-common/tests/observation.rs`
- Create: `scripts/legofs_observe.py`
- Modify: `components/legofs/legofs-common/src/lib.rs`
- Modify: `components/legofs/legofs-client/src/lib.rs`
- Modify: `components/legofs/legofs-intercept/src/lib.rs`
- Modify: `components/legofs/legofs-server/src/lib.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Modify: `guest/legofs_io500_init.sh`
- Modify: `guest/legofs_io500_rank.sh`
- Modify: `scripts/legofs_io500.py`
- Modify: `run-legofs-io500.sh`
- Modify: `tests/test_legofs_io500_runtime.py`
- Modify: `tests/test_legofs_evidence.py`

### 1.1 先写会失败的 common tests

- [ ] 在 `legofs-common/tests/observation.rs` 写具体测试：

  - component/root/semantic/stage discriminant 与上述表逐项相等；
  - `size_of::<ObservationEvent>() == 64` 且 encode/decode 明确 little-endian；
  - major 不匹配拒绝，未知 minor 仅在 record size 可跳过时接受；
  - `Off` 的 fake clock read count 为 0、arena open count 为 0、event count 为 0；
  - trace ID 是 `(producer_slot << 48) | local_sequence`，sequence 0 和 wrap 都 fail-closed 到 observation invalid；
  - sampling 对同一 `(run_id, process incarnation, trace_id, shift)` 确定，shift 0 全选；
  - histogram 在 100ns、1us、1ms、1s、600s 的 decoded representative 相对误差 `<=0.02`；
  - underflow/overflow/bin saturation 均有独立 counter；
  - 第九个 producer 不争用已有 slot，而是设置 `producer_overflow`；
  - 非tmpfs/ramfs directory、symlink target、pre-existing arena filename均fail disabled，不覆盖文件；
  - arena 初始化失败、record overflow、scope 重复 finish 都不 panic，filesystem result mock 保持不变。

- [ ] 远端执行并确认因 module/API 不存在而失败：

  ```bash
  ./scripts/sync_legofs_to_vlm_server.sh
  ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv && \
    source scripts/legofs_toolchain_path.sh && \
    legofs_toolchain_activate observation-test bash cargo rustc cc ar ld python3 && \
    cargo test --manifest-path components/legofs/Cargo.toml \
      -p legofs-common --test observation -- --nocapture'
  ```

  Expected failure: unresolved `legofs_common::observation`，不是 unrelated compile failure。

### 1.2 实现无业务依赖 runtime

- [ ] 在 `legofs-common/src/lib.rs` 导出 `pub mod observation;`，实现 1.2--1.4 的类型、arena、histogram、TLS producer registry、saturating counters、scope lifecycle 和 status flags。

- [ ] `ObserverHandle::initialize` 必须捕获所有 filesystem/mmap/config 错误并返回带 invalid status 的 disabled handle；不得把错误返回给 LegofsClient/LegofsServer constructor。

- [ ] clock backend 使用 `clock_gettime(CLOCK_MONOTONIC)`；enabled mode 初始化时做 4096 次 back-to-back read，记录 p50/p99 read cost。不同 VM timestamp 不相减。

- [ ] 添加一个 test-only `ClockSource` 和 `ArenaFactory`，生产构建静态分派到 libc 实现；不要在热路径使用 `dyn Trait`。

- [ ] 跑 Task 1.1 测试直至通过，再跑：

  ```bash
  cargo test --manifest-path components/legofs/Cargo.toml -p legofs-common observation
  ```

### 1.3 接 syscall 根，不改 syscall 分支

- [ ] `LegofsClient` 新增一个 `ObserverHandle` 字段。`LegofsClient::new()` 从 env 构造 client identity；tests 使用 `new_with_observer(ObserverHandle::off())` 或现有 constructor 的 Off default。

- [ ] 增加纯分类函数 `root_syscall_family(num, flags)`。对 `open/openat(O_CREAT)` root 为 `Create`，普通 open 为 `Open`；`getdents64` 为 `Readdir`；未知 syscall 为 `Other`。分类不得解引用或复制路径。

- [ ] `LegofsClient::syscall` 只增加 root context 和 `ClientSemantics` parent scope；原 `syscall_inner` match、error mapping 和 `SyscallDisposition` 顺序保持原样。

- [ ] `legofs-intercept::dispatch_syscall` 用同一 context 覆盖 `SyscallIntercept/hook_to_client` 和 `result_translate`。增加 `LegofsClient::syscall_with_context`，而现有 public `syscall` 为非-intercept caller 自行创建 context；不得生成两个 root trace。

- [ ] 现有 `PosixPathStats` 和 syscall disposition 保留；summary schema 增加 `observation_status` 与 arena filename，不删除/改名旧字段。用 adapter 将已有全量 counters 映射到 O1 component counters，并标记 `coverage="legacy_adapter"`。

- [ ] 测试 handled/rejected/non-LegoFS-forward/forbidden-LegoFS-forward 在 Off、Aggregate、observer-init-failure 三种情况下返回与 errno 完全相同；测试 Off summary 不声明 runtime event。

### 1.4 接 server startup 和安全导出

- [ ] 在 `start_cxl_server` 第一条现有 startup operation 前构造 server observer。仅在 `start_cxl_server` 外围记录已存在的 mapping、authority open、namespace recovery、advanced control、listener/lane provision 阶段；不移动 constructor 或 readiness 顺序。

- [ ] `LegofsServer::new_with_observer(&cfg, observer)` 先只保存 handle；现有 `LegofsServer::new` 委托 Off，保证旧 tests 不需环境变量。

- [ ] 在 client/server guest init 都创建 `/tmp/legofs-observation`，以 cmdline 中的 opaque run id、mode、shift、arena bytes 导出 env。禁止从 guest 自行选择不同 sampling profile。

- [ ] Runner 将真实MPI rank endpoint集合固定为 `0..client_count-1` 并传给server observer。Bootstrap request已有 `process_id/exec_incarnation/endpoint_id`；server注册本机identity record时复用这些字段，不改bootstrap frame。Preflight、post-run exporter和inspector的高编号lane只能进入diagnostic bank。

- [ ] 新增 `LEGOFS_DUMP_OBSERVATION` command。每个文件输出：

  ```text
  LEGOFS_OBSERVATION_BEGIN role=<role> endpoint=<n> file=<basename> bytes=<n> sha256=<hex>
  <bounded base64 lines>
  LEGOFS_OBSERVATION_END role=<role> endpoint=<n> file=<basename>
  ```

  export 前不 kill server、不改变 gate；binary header 的 `active_scopes`、`active_requests`、`pending_persistence` 非零时保存文件但标记 snapshot incomplete。

- [ ] Runner decode 到 `bundle/observation/raw/`。解析失败写入 `observation_error` 和 validity flags，但不得覆盖 IO500 filesystem/verifier status。

- [ ] `scripts/legofs_observe.py` 此阶段实现 `decode`、`validate`、`compare` 子命令，先输出 adapter-based `component-summary.json`；未接组件明确写 `coverage=not_instrumented_at_o1`，不能伪造零耗时。

### 1.5 Runner contract tests

- [ ] 在 Python tests 写失败用例后实现：

  - CLI 只接受 `default|off|aggregate|sampled`；arena 范围 8--64 MiB；shift 0--20；
  - profile manifest与手写mode/shift/arena互斥，schema digest或profile hash不匹配时在启动QEMU前拒绝；
  - QEMU cmdline/guest env 精确传播相同 run id/mode/shift/size；
  - workload endpoint集合只包含真实rank lanes，diagnostic lanes不进入IO500 matrix；
  - default 不设置 `LEGOFS_OBSERVATION_MODE`；
  - begin/end role/endpoint/filename 不匹配、base64 截断、长度不符、digest 不符全部拒绝；
  - observation export 位于 MPI completion window 后；
  - phase window投影传播realtime/monotonic与guest-sync误差，边界事件标为ambiguous而不是静默归类；
  - observer failure 只使 `observation_valid=false`，保留 `filesystem_valid` 和 `io500_validity`；
  - existing `ServingSqe/ServingCqe` byte fixtures 未改变；
  - no TCP/tarpc/fallback assertions 仍执行。

- [ ] 远端运行：

  ```bash
  python3 -m unittest tests.test_legofs_io500_runtime tests.test_legofs_evidence
  cargo test --manifest-path components/legofs/Cargo.toml -p legofs-client observation
  cargo test --manifest-path components/legofs/Cargo.toml -p legofs-intercept observation
  cargo test --manifest-path components/legofs/Cargo.toml -p legofs-server observation
  ```

### 1.6 O1 真实门禁

- [ ] 增量构建，只重建 LegoFS/syscall intercept/payload：

  ```bash
  ./scripts/sync_legofs_to_vlm_server.sh
  ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv && \
    ./scripts/rebuild_legofs_io500_payload.sh --jobs 64'
  ```

- [ ] 先各运行一组 `default`、显式 Off、Aggregate 2C1S tiny changed-path gate：

  ```bash
  ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv && \
    ./run-legofs-io500.sh --run-only --stage tiny --server-count 1 \
      --client-count 2 --serving-transport cxl --timeout 7200 \
      --result-label obs-o1-default-2c1s-tiny-r1'

  ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv && \
    ./run-legofs-io500.sh --run-only --stage tiny --server-count 1 \
      --client-count 2 --serving-transport cxl --observation-mode off \
      --timeout 7200 --result-label obs-o1-off-2c1s-tiny-r1'

  ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv && \
    ./run-legofs-io500.sh --run-only --stage tiny --server-count 1 \
      --client-count 2 --serving-transport cxl --observation-mode aggregate \
      --observation-sample-shift 4 --observation-arena-mib 12 \
      --timeout 7200 --result-label obs-o1-aggregate-s4-2c1s-tiny-r1'
  ```

- [ ] Correctness exit：所有 tiny phases 完成；errno/namespace/content/verifier 与 Task 0 一致；`LegoFS-owned forward=0`；post-ready TCP/tarpc/fallback=0；Off 无 arena/clock/event；Aggregate arena 覆盖恰好两个 rank process 和一个 server process，producer overflow、hist saturation、export error 均为 0。

- [ ] 以 `sample_shift=4,6,8` 为候选，按 Latin-square 顺序运行至少五组 `(default, off, aggregate)` paired triples。选择满足 Aggregate 对 Off protected phase median regression `<=3%` 的最小 shift；若全部失败，O1 阻塞，不靠删 probe 或只挑最快样本通过。Default 对显式 Off 也必须 `<=3%`。

- [ ] 用 `scripts/legofs_observe.py freeze-profile` 将accepted mode、shift、arena bytes、producer slots、histogram参数、idle sample stride和schema digest写入 `target/results/legofs-io500/observation-profiles/o1-aggregate-v1.json`。后续run使用 `--observation-profile-manifest`，不得单边修改。样本不足的 percentile 显式输出 `insufficient_samples`，转由 O4 Sampled 诊断。

- [ ] `git diff --check`、两级 `git status --short`，停在 review checkpoint，不提交。

---

## Task 2（O2）：闭合 CXL client transport、authority progress 与 dispatcher

**Files:**

- Modify: `components/legofs/legofs-client/src/cxl_serving.rs`
- Modify: `components/legofs/legofs-server/src/cxl_serving.rs`
- Modify: `components/legofs/legofs-server/src/dispatcher.rs`
- Modify: `components/legofs/legofs-common/src/fs_ops.rs`
- Modify: `components/legofs/legofs-common/tests/serving_transport.rs`
- Modify: `components/legofs/legofs-client/tests/cxl_serving.rs`
- Modify: `components/legofs/legofs-server/tests/cxl_authority_progress.rs`
- Modify: `components/legofs/legofs-server/tests/cxl_dispatch_equivalence.rs`
- Modify: `scripts/legofs_observe.py`
- Modify: `tests/test_legofs_io500_runtime.py`

### 2.1 先固定“无 wire 改动”测试

- [ ] 为当前 `ServingSqe`、`ServingCqe`、representative `FsOp/FsResponse` 保存 encode byte fixtures。测试加 observer 前后 byte-for-byte 相同；`flags` 仍为 0，body length/opcode/request_id/op_id 不变。

- [ ] 写 request multiset tests：正常四边相等；缺 observe、重复 CQE、request_id 相同但 lane generation 不同、op_id mismatch 都必须被 analyzer 拒绝。

- [ ] 写语义分类 exhaustive test：每个当前 `FsOp` variant 映射一个 `SemanticOperationFamily`。在 `fs_ops.rs` 提供纯方法，client/server 共用，禁止两份手写表漂移。

- [ ] 运行 targeted tests 并确认先因 observer fields/stages 不存在而失败。

### 2.2 Client transport 精确分段

- [ ] `CxlServingClient` 保存 cloned `ObserverHandle` 和 bootstrap 时注册的 identity index。现有 constructors 默认为 Off；LegofsClient 创建 CXL client 后显式绑定 process observer。

- [ ] 在 `call()` 中测 encode，在 completion 后测 decode；`call_encoded()` 保留原单 lane call gate、request ID allocation、submit 和 poll loop顺序，只被动记录：

  ```text
  call_gate_wait
  sq_credit_observe
  sq_publish
  cq_active_poll iterations; Sampled active ns
  cq_sleep calls/requested ns; Sampled actual ns
  cq_detection_bound
  response bytes / result
  ```

- [ ] 不再把 `sq_credit_wait_ns=0` 解释为“没有排队”。`lane.submit` 若直接返回 full，只记录 `sq_full_observed`；不能增加 EAGAIN、timeout、lane/request 回收或新的 wait loop。

- [ ] request_id/op_id仍按原逻辑产生；只有`lane.submit`成功返回sequence后才更新submit digest并记录trace→request link。CQ sequence/generation/disposition完成原验证且被消费后才更新consume digest。失败尝试另计result，不得用observation trace ID生成request ID。

- [ ] CQ poll 保留 64 spins 后 10us sleep 的原行为；Aggregate只计数poll/sleep和requested sleep ns，Sampled才测实际sleep/scheduler interval及同进程“最后一次 empty poll 到 completion observe”的上界；不调整阈值。

### 2.3 Authority progress 精确分段

- [ ] `ActiveLane` 增加本机 observer handle、identity index 和 `last_sampled_empty_poll_ns`。它们不进入 `LaneAuthorityTimingSnapshot` 或 CXL layout。

- [ ] progress loop对workload lane记录 lane scan count、busy skip、dispatch-permit denial、empty poll，以及从最近一次被采样的known-empty observation到发现SQE的 detection upper bound。Aggregate每1024个empty rounds才读一次clock；Sampled目标run可用更密集采样。不能把该保守上界当真实单向延迟，也不能在rank lane完成clean release后继续把idle scan写进workload bank。

- [ ] 将现有 `authority_queue_wait_ns` 的统一报告名改为真实含义 `scheduler_wait_after_observe_ns`；保留旧 evidence 字段作为 adapter，不改 CXL timing evidence bytes。

- [ ] 从 `poll_request()` 成功时创建 server-local request context，更新 observe digest；tokio spawned task 开始时结束 scheduler wait，dispatcher 返回时结束 active dispatch；CQ publish 成功时更新 publish digest。

- [ ] 不改变 semaphore、busy CAS、spawn、completion publication guard 或 CQ publication 顺序。

### 2.4 Dispatcher codec 分离

- [ ] `CxlFsDispatcher::dispatch` 分别测 `decode_op`、opcode validation/route、`dispatch_owned` parent、`encode_response`。`dispatch_owned` 原 match 顺序和 service method 不动。

- [ ] `LaneDispatcher` 把 request context传入 client/internal/recovery dispatcher；不把 trace 放进 wire。尚未触达的 authority/recovery 分支输出 `profile_not_reached`，不是零成本结论。

- [ ] Tests 使用同一 request body 同时经过 observed Off/Aggregate dispatcher，比较 response/error 和 service side effects完全相同。

### 2.5 Analyzer transport ledger

- [ ] `legofs_observe.py` 生成：

  ```text
  client_remote_wait_ns
  correlated_server_request_ns
  transport_handoff_ns = remote_wait - server_request
  sq_detection_upper_bound_ns
  cq_detection_upper_bound_ns
  remaining_unexplained_ns
  ```

  只有四边 digest/count 全相等才能计算 aggregate handoff。负 remainder、parent 越界或 identity mismatch 令 observation invalid，禁止 clamp 到 0。

- [ ] 输出每 semantic family 的 calls、request/response bytes、polls、sleeps、server scans、permit denials 和 p50/p95/p99；并保留 `non_additive` 标识，不能把并发 server service sum 当 wall share。

### 2.6 O2 测试与真实门禁

- [ ] 远端通过：

  ```bash
  cargo test --manifest-path components/legofs/Cargo.toml -p legofs-common serving_transport
  cargo test --manifest-path components/legofs/Cargo.toml -p legofs-client cxl_serving
  cargo test --manifest-path components/legofs/Cargo.toml -p legofs-server cxl_authority_progress
  cargo test --manifest-path components/legofs/Cargo.toml -p legofs-server cxl_dispatch_equivalence
  python3 -m unittest tests.test_legofs_io500_runtime
  ```

- [ ] 增量 payload rebuild 后运行冻结 Aggregate profile 的完整 2C1S tiny，label `obs-o2-transport-2c1s-tiny-r1`。

- [ ] Exit：submitted/observed/published/consumed count/xor/sum 全相等；SQE/CQE byte fixtures不变；all phases/correctness/zero serving TCP通过；当前约 `111.7 ms/call` 匿名差额至少被分成 server service、SQ/CQ detection upper bounds、handoff 和 explicit unaccounted，不能仍只有一个 `cq_wait` 桶。

- [ ] 若 instrumentation 后 unaccounted 仍大，只能补 O2 probe 或修 analyzer；不得在此任务修改 polling 算法。

- [ ] 以同一O1 profile重复至少五组Off/Aggregate pairs；累计protected median regression必须`<=3%`，否则O2不接受。

- [ ] `git diff --check`、status、review checkpoint，不提交。

---

## Task 3（O3）：接 create/stat/unlink/readdir 的 metadata/lifecycle/arena/persistence 组件矩阵

**Files:**

- Modify: `components/legofs/legofs-client/src/lib.rs`
- Modify: `components/legofs/legofs-common/src/metadata/metadata_storage.rs`
- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Modify: `components/legofs/legofs-common/src/persistence.rs`
- Modify: `components/legofs/legofs-common/src/range_persist.rs`
- Modify: `components/legofs/legofs-server/src/rpc.rs`
- Modify: `scripts/legofs_observe.py`
- Modify: `tests/test_legofs_evidence.py`
- Modify: existing metadata/lifecycle/persistence unit tests in the files above

### 3.1 Observer 传递而非 global business singleton

- [ ] 为 `DashMapMetadataStorage<RWLockMetadataWrapper>` 增加 `new_with_observer`；trait `new()` 委托 Off。为 `LifecycleStore` 增加 `open_observed/open_bounded_observed`；旧 `open/open_bounded` 委托 Off。为 `WalWriter` 增加 `open*_observed`；旧 constructors 委托 Off。

- [ ] `LegofsServer::new_with_observer` 将同一 handle 传入 metadata、lifecycle、WAL/range persistence；不得让 common observer 反向依赖 server/client 类型。

- [ ] Constructor equivalence tests 比较 Off 与 observed store 的 root inode、WAL replay、allocator/lifecycle state 和 fault injection结果。

### 3.2 安全 lock wait/hold 计时

- [ ] 在 observation runtime实现下列wrapper；计时开始在lock前，获得guard后只读一次clock，Drop中先捕获hold end、释放真实guard，再写observer。Off路径仍只执行原`mutex.lock()`，不调用`try_lock`：

  ```rust
  pub fn lock_observed<'a, T>(
      &self,
      mutex: &'a std::sync::Mutex<T>,
      context: ObservationContext,
      wait_key: ObservationKey,
      hold_key: ObservationKey,
  ) -> std::sync::LockResult<ObservedMutexGuard<'a, T>>;
  ```

  `ObservedMutexGuard`实现`Deref/DerefMut`；poisoned lock仍返回poisoned result，不能吞掉或改成success。

- [ ] Tests 证明：observer record callback 看见 mutex 已可重新获得；poison/error 与原路径一致；early return/`?` 也只关闭一次 scope；没有额外 map traversal。

- [ ] 只替换 create/stat/unlink/readdir 调用闭包里的现有 `mutation`、lifecycle `state`、WAL `state` lock。不得借机替换 mutex、缩短或拆分 critical section。

### 3.3 Client 与 direct metadata read

- [ ] 对 root create/stat/unlink/readdir 记录 local validation、namespace resolution、FD/OFD、local finalization，以及 logical CXL sub-op count。

- [ ] 对当前实际 direct-read 路径记录 admission、publication/root descriptor load、payload read、revalidation、cache hit/miss/invalidation、snapshot acquire/release 和 bytes。若 single-authority minimal profile没有 TxnMarker，标记 `profile_not_reached`；不得为观测新增 marker read。

- [ ] 每次 CXL request沿用 O2 semantic family，`openat(O_CREAT)` root family 仍是 Create，而其 lookup/create/open-set 子请求分别按真实 semantic family计数。

### 3.4 Namespace、lifecycle、arena、persistence

- [ ] `create_logged/create_logged_batch/remove_logged/remove_logged_batch_retaining/read/read_by_inode/read_dirents` 记录已有 records、clone/copy bytes、fanout、lock wait/hold 和 result。只使用当前函数已经持有的 path length/record count等标量，不再遍历。

- [ ] `LifecycleStore` 将现有 reserve/stage/commit/publish、retry、participant、dependency wait和 arena acquire各 stage汇入统一 schema。保留现有 audit counters，adapter 与新 counters必须逐项等价后才允许未来删除旧字段。

- [ ] `emit_transition_with_evidence` 在现有 `trace.enabled` early return 前写一个 compact Aggregate transition pair counter；不构造字符串，不读取额外 state。对象级 event留到 O4。

- [ ] `WalWriter::append_batch` 和 range persist记录 enqueue、lock/queue wait、batch records/bytes、provider duration、barrier count/result。不得移动 `write_all/fsync/pmem_wmb` 或改变 failure rollback。HostAgent durable orphan等语义不在本任务修改。

- [ ] 所有 work amplification 指标按 root 与 semantic 两轴聚合：CXL calls/op、metadata records/op、arena reservations/op、logical/mapped bytes/op、barriers/op。

### 3.5 O3 单元和 analyzer tests

- [ ] 写并通过：

  - create success/exists、unlink final link/open OFD、stat hit/miss、readdir empty/nonempty 的业务结果与 Off相同；
  - WAL append fault、fsync fault、lifecycle failpoint 的 record/state prefix不变；
  - legacy adapter 与新全量 counters counts/bytes/barriers相等；
  - nested parent不重复加入 exclusive sum；
  - async server requests overlap时 service sum可大于 wall，并明确 non-additive；
  - operation matrix缺任何 active family时 observation invalid；
  - `dynamic_mmap_calls` 字段名保持已确认语义。

- [ ] 远端运行相关 Rust tests、`python3 -m unittest tests.test_legofs_evidence tests.test_legofs_io500_runtime`，再 incremental payload rebuild。

### 3.6 O3 真实门禁

- [ ] 先跑 frozen Aggregate `2C1S metadata-smoke`：

  ```bash
  ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv && \
    ./run-legofs-io500.sh --run-only --stage metadata-smoke \
      --server-count 1 --client-count 2 --serving-transport cxl \
      --observation-profile-manifest \
        target/results/legofs-io500/observation-profiles/o1-aggregate-v1.json \
      --timeout 7200 \
      --result-label obs-o3-metadata-2c1s-r1'
  ```

- [ ] 再跑相同 profile 完整 `2C1S tiny`，label `obs-o3-full-2c1s-tiny-r1`。

- [ ] Exit：两次 all enabled phases完成；输出 `root syscall family × component`、`semantic family × component`、work amplification矩阵；create/stat/unlink/readdir 每类至少有非零 root count、明确 server path和业务 verifier；barriers/records/arena counts与旧 audit闭合；no extra backend/CXL read/write assertion通过。

- [ ] 报告各phase的GiB/s或kIOPS与elapsed，并报告generic operation-family的ns/op、p50/p95/p99/p99.9（样本不足明确标记）、三大waits、三大amplification和unaccounted。O3 Aggregate不把无timestamp histogram硬切成phase；精确phase causal分布留给O4 events。禁止将setup/precondition operations冒充目标phase。

- [ ] 重复至少五组Off/Aggregate pairs，确认加入metadata/lifecycle/persistence probe后累计protected median regression仍`<=3%`。

- [ ] `git diff --check`、status、review checkpoint，不提交。

---

## Task 4（O4）：实现 Sampled flight recorder、causal DAG 和被动状态重建

**Files:**

- Modify: `components/legofs/legofs-common/src/observation/arena.rs`
- Modify: `components/legofs/legofs-common/src/observation/runtime.rs`
- Modify: `components/legofs/legofs-common/src/lifecycle.rs`
- Modify: `components/legofs/legofs-common/src/serving_transport/lane.rs`
- Modify: `components/legofs/legofs-client/src/cxl_serving.rs`
- Modify: `components/legofs/legofs-server/src/cxl_serving.rs`
- Modify: `scripts/legofs_observe.py`
- Modify: `tests/test_legofs_evidence.py`
- Modify: `tests/test_legofs_io500_runtime.py`

### 4.1 先写 synthetic negative traces

- [ ] Python fixtures构造并拒绝：missing scope exit、duplicate completion、session/lane generation mismatch、request只在一侧出现、negative remainder、child越过parent、ring drop却声明complete、transition generation倒退、SQE/CQE不平衡。

- [ ] Rust tests构造 ring wrap边界，证明 producer只写自己的 region；exact capacity最后一个 event成功、下一条只加 drop；event publish index采用 release，decoder只读取完整 committed records。

- [ ] 先运行并确认缺 sampled decoder/ring API而失败。

### 4.2 实现 bounded events

- [ ] Sampled 包含 Aggregate全部 counters/hist。对选中 trace写 Begin/End/Counter/Link/Transition 64-byte records；workload期间不 drain。

- [ ] client root `trace_id`仍由 thread slot+sequence生成；server request生成自己的 local trace。跨进程 join只使用完整 request identity。O4 2C1S tiny固定 `sample_shift=0`，因此不需要通过 wire传播 sample bit且所有目标 trace可闭合。

- [ ] `RequestIdentityRecord` 只能在 lane bootstrap/generation变化时注册。Steady-state event通过 `identity_index`引用；identity table满令 observation invalid，不回收旧 generation。

- [ ] `serving_transport/lane.rs` 只在其现有 submit/poll/complete点调用 observer；不把 event index、timestamp或 trace field写进 SQ/CQ shared memory。

### 4.3 被动状态事件

- [ ] 在现有 lifecycle transition位置记录 machine ID、已有 object/FileId、before/after、generation/sequence、reason/result和当前 op/request identity。锁内只捕获已有标量，event写在 guard释放后。

- [ ] lane request state只观察现有 `free/submitted/observed/completed/consumed/retired`边；metadata/WAL只观察已有 durable transition。不得在线校验、拒绝、补偿或修复。

- [ ] Analyzer生成 `state-transitions.json`，报告 residence、retry amplification、illegal observed pair、generation anomaly和 backlog；异常只改变 observation validity。

### 4.4 Causal DAG 与 exclusive reconciliation

- [ ] 按 `(process identity, trace_id)`重建本地 intervals，再通过复合 request identity连 client/server。对同进程 child interval做 union后计算 parent exclusive，禁止简单相加 nested intervals。

- [ ] Authority并发 request分别报告 per-op service和 concurrency；critical-path share以 client parent wall为分母，server service sum仅作 work cost。

- [ ] 生成 spec规定的五个文件：

  ```text
  component-summary.json
  operation-component-matrix.csv
  critical-path.json
  state-transitions.json
  report.md
  ```

- [ ] 每份产物带 schema、run/profile/provenance、clock read cost、drops、active work、coverage和五个 validity字段。

### 4.5 O4 真实门禁

- [ ] Remote tests全过后 rebuild payload，运行：

  ```bash
  ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv && \
    ./run-legofs-io500.sh --run-only --stage tiny --server-count 1 \
      --client-count 2 --serving-transport cxl \
      --observation-mode sampled --observation-sample-shift 0 \
      --observation-arena-mib 16 --timeout 7200 \
      --result-label obs-o4-sampled-2c1s-tiny-r1'
  ```

- [ ] 同 profile跑 `metadata-smoke`，label `obs-o4-sampled-metadata-2c1s-r1`。

- [ ] Exit：`dropped_events=0`、producer/identity overflow=0、active request/persistence=0、四边 request join 100%、`trace_complete=true`；syscall和authority账本 unaccounted均 `<=5%`。若 16MiB shift0不足，先减少非必要重复 event而不是增大默认；仍不足才使用 runner明确增大且报告 default gate失败，不能隐瞒 drop。

- [ ] Correctness/zero serving TCP保持；Sampled结果只标诊断，不能作 official score。

- [ ] 另以冻结Aggregate profile重复至少五组Off/Aggregate pairs；Sampled自身不受3%门禁，但其代码加入后Off/Aggregate分支仍必须满足累计`<=3%`。

- [ ] `git diff --check`、status、review checkpoint，不提交。

---

## Task 5（O5）：联合 host `/proc`、perf 与最终 component report

**Files:**

- Modify: `scripts/legofs_io500.py`
- Modify: `scripts/legofs_observe.py`
- Modify: `run-legofs-io500.sh`
- Modify: `tests/test_legofs_io500_runtime.py`
- Modify: `tests/test_legofs_evidence.py`

### 5.1 扩展现有 host process window

- [ ] 将 `process_resource_sample`改为接收可注入 proc root，保存 process和每个 TID的：user/system CPU、minor/major faults、voluntary/nonvoluntary context switches、read/write bytes、`schedstat` run/wait/timeslices、thread comm。

- [ ] QEMU每个 process独立，vCPU threads按 `/proc/<pid>/task/*/comm`分类；CXLMemSim独立。无法分类的 thread保留 raw TID/comm，不猜成 LegoFS component。

- [ ] Tests用临时 fake proc树验证字段 index、process退出、TID新增/消失、counter wrap/negative delta全部 fail explicit，不伪造0。

### 5.2 可选 perf lifecycle

- [ ] `--host-profiler stat` 在 MPI phase window前 attach每个 owned QEMU/CXLMemSim PID，采集：

  ```text
  task-clock,cycles,instructions,context-switches,cpu-migrations,
  page-faults,cache-references,cache-misses
  ```

  每个 PID单独输出到 bundle；phase结束后先停止/等待 perf，再解析。权限/PMU不支持时记录 `unavailable`和stderr，不产生零计数。

- [ ] `--host-profiler record` 只用于明确诊断 run；保存 command、PID/TID scope、`perf.data`和`perf report --stdio`。它不能和 Off/no-record run直接计算性能 improvement。

- [ ] 所有 profiler subprocess加入现有 OwnedProcess cleanup。异常、timeout或runner中断后要求 `owned_profiler_processes_remaining=[]`。

### 5.3 联合而不混淆成本

- [ ] Analyzer按同一 host phase window将 `/proc/perf`附在 component report；明确 QEMU CPU包含 guest/Linux/LegoFS/TCG，不能称为某个 component exclusive time。

- [ ] `report.md` 同时给：IO500 GiB/s/kIOPS、component critical shares、host CPU equivalents、QEMU vCPU tail、CXLMemSim CPU/I/O、perf IPC/cache miss；只在 sampled stack支持时做“可能相关”推断。

- [ ] profiler off时不启动 subprocess、不读取 perf、不留下字段为假0；manifest明确 `host_profiler=off`。

### 5.4 O5 真实门禁

- [ ] 先跑 profiler off的 frozen Aggregate完整 2C1S tiny，label `obs-o5-prof-off-2c1s-tiny-r1`；验证与 O4前的 Off/Aggregate protected regression `<=3%`。

- [ ] 再跑 `--host-profiler stat` 的完整 2C1S tiny，label `obs-o5-perf-stat-2c1s-tiny-r1`；该运行只作诊断，不与前者声称score speedup。

- [ ] 跑 profiler stat的 `2C1S metadata-smoke`，并对一个最慢目标窗口另跑 `record` diagnostic；不得开启 full coherence trace作为性能样本。

- [ ] Exit：所有 profiler PIDs被回收；每个 QEMU、vCPU group和CXLMemSim有独立scope或明确 unavailable；最终五份 component产物生成；filesystem/IO500/observation/performance validity相互独立。

- [ ] profiler off条件下重复至少五组Off/Aggregate pairs；host-profiler代码加入后累计protected median regression仍须`<=3%`。

- [ ] `git diff --check`、status、review checkpoint，不提交。

---

## Task 6（O6）：冻结首个可信观测基线并只选择下一轮候选

**Files:**

- Modify only if evidence requires parser/report correction: `scripts/legofs_observe.py`, corresponding tests
- Write result artifacts only on remote: `target/results/legofs-io500/<label>/observation/`
- Update documentation only after user review; do not commit

### 6.1 最终 paired baseline

- [ ] 使用 O1冻结的 Aggregate sampling profile、相同 QEMU/CXLMemSim binaries、5-vCPU topology、64GiB Type-3 region、ssd-stream配置和2C1S topology，运行至少五组 Off/Aggregate pairs。每对交替顺序，pair之间不改源码/manifest/platform。

- [ ] 同时运行至少五组 Aggregate `metadata-smoke`，用于 operation matrix稳定性；单次 Sampled shift0只补 causal证据，不进入median。

- [ ] `scripts/legofs_observe.py compare` 计算 median、MAD、rMAD、pair deltas并检查：

  - Aggregate对Off各protected phase median regression `<=3%`；
  - schema/mode/shift/arena/clock/platform provenance一致；
  - no drops/saturation/overflow；
  - LegoFS-owned forward=0、post-ready serving TCP/tarpc/fallback=0；
  - SQE/CQE/request/active work闭合；
  - syscall和authority unaccounted均`<=5%`；
  - IO500 completion、预期tiny validity、内容校验和verifier与Task 0一致。

- [ ] 任一失败都保持 O6未完成。修复只允许观测点或analyzer；若证据指向业务bug，另开 correctness设计，不能在本计划偷偷修算法。

### 6.2 首份报告必须给出数值答案

- [ ] `report.md` 直接回答：

  1. r114平均约111.7ms/call匿名CQ差额中，server service、SQ检测上界、CQ检测上界、其他 handoff 和仍未解释时间各为多少ns/call和百分比；
  2. create/stat/unlink/readdir每syscall的CXL calls、authority messages、metadata records、arena reservations、logical/mapped bytes和persistence barriers；
  3. 各操作p50/p95/p99/p99.9的最大贡献组件；
  4. 主因属于单组件service、同步往返放大、锁/queue串行、persistence barrier还是QEMU/TCG调度；
  5. 哪一个组件有最大可消除critical-path share且不要求同时改变其他组件语义。

- [ ] 每个百分比同时给分子、分母、additive/non-additive性质。不能把server并发service sum或host CPU share直接当syscall wall百分比。

- [ ] 每个IO500 phase统一报告GiB/s或kIOPS、elapsed和相对Task 0及最终Off median的delta。拓扑不同的数据只并列，不算speedup。

### 6.3 只生成可证伪候选，不实现优化

- [ ] 按下式给组件排名：critical-path removable share优先，其次tail和work amplification；排除需要跨组件语义改变、硬件私有能力或benchmark特判的候选。

- [ ] 对排名第一项写一个下一轮候选卡：

  ```text
  target operation family
  target component
  falsifiable hypothesis
  exact counters expected to decrease
  protected counters that must not move
  unit/integration/2C1S gates
  paired acceptance metric
  rollback criterion
  ```

- [ ] 不在本任务修改目标组件。用户确认候选后，先写独立optimization design/plan，再按“一个operation family×一个component”实施。

- [ ] Review checkpoint：报告 O1--O6完成矩阵、所有远端result labels和仍缺证据；`git diff --check`、status，不提交。

---

## 2. 每个任务共用的远端执行序列

除 Task 0 外，每个实现任务都按以下顺序，不得直接跳到IO500：

```text
local apply_patch
-> local git diff --check
-> sync_legofs_to_vlm_server.sh
-> remote targeted Rust/Python tests
-> remote rebuild_legofs_io500_payload.sh --jobs 64
-> remote 2C1S targeted stage（若该任务定义）
-> remote complete 2C1S tiny
-> decode/analyze/validity gate
-> review checkpoint
```

远端构建命令固定使用仓库脚本解析toolchain PATH；不得重新引入 `cxl-bi-tools`探测，也不得全平台重建：

```bash
./scripts/sync_legofs_to_vlm_server.sh
ssh vlm-server 'cd /home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv && \
  ./scripts/rebuild_legofs_io500_payload.sh --jobs 64'
```

若 payload rebuild 失败，先报告CPU/RAM/disk/process证据；只在资源实际吃紧时清理该远端run的已确认临时产物。不得删除local workspace、远端platform/toolchain cache或用户未确认的result bundle。

## 3. 完成定义

本计划只有同时满足以下条件才完成：

- O1--O5每阶段均有真实2C1S QEMU+CXL tiny产物，O3--O5另有metadata定向产物；
- Off零clock/arena/event，Aggregate overhead门禁通过，Sampled bounded/drop-free；
- CXL wire bytes和硬件模型未改；
- 全量request multiset与sampled逐请求因果闭合；
- create/stat/unlink/readdir component矩阵与work amplification可复现；
- syscall/authority unaccounted均不超过5%；
- host profiler范围和不可用原因可信；
- 首份报告回答五个根因问题，并只提出一个下一轮候选；
- 没有任何观测改动改变POSIX结果、IO500 verifier、post-ready CXL-only serving或persistence/recovery语义；
- 没有未经用户授权的commit。

在这些条件满足之前，“已经能够逐组件优化”只能是目标，不能作为完成声明。
