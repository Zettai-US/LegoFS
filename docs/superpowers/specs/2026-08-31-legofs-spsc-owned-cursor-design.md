# LegoFS SPSC Lane-Owned Cursor Optimization Design

状态：已实现并拒绝（2C1S tiny 总 scored-phase 改善 0.18%，低于 20% 门禁）

日期：2026-08-31

## 1. 目标

第一轮优化只改 LegoFS CXL serving lane 的请求生命周期，目标是在不改变 syscall 语义、
namespace/lifecycle/persistence 状态机、SQ/CQ ABI、CXL region layout 或硬件模型的情况下，删除
SPSC fast path 中本端已经知道却仍重复从 CXL region 读取的 cursor 与 readiness。

成功必须同时满足：

- 真实 QEMU+CXL BI `2C1S` IO500 路径正确完成；
- post-ready TCP/tarpc/Blob/fallback 仍为零；
- 目标 IO500 phase 的 `Off` median throughput 提升
  `> max(20%, 2 × rMAD)`；
- protected phase median regression 不超过 3%；
- shared SQ/CQ 序列、request identity、retirement 和 recovery 证据不弱化。

本设计不宣称解决全部性能问题。通过后下一轮仍须消除
`open(existing, RO) -> metadata/open-set/snapshot/release/close` 的控制往返放大。

## 2. 已有证据

`obs-o1-pair-p5-off-s4-2c1s-tiny-r1` 使用 2 个独立 client guest、1 个 server guest、
共享 64 GiB CXL Type-3/BI region，共执行 2,873 次 CXL serving 请求：

| 区间 | 总计 | ns/request | 占 client transport (`SQ publish + CQ wait`) |
|---|---:|---:|---:|
| client SQ publish | 56.270 s | 19.59 ms | 12.0% |
| client CQ wait | 411.939 s | 143.38 ms | 88.0% |
| authority queue | 26.485 s | 9.22 ms | non-additive |
| dispatcher backend | 44.905 s | 15.63 ms | non-additive |
| authority CQ publish | 17.692 s | 6.16 ms | non-additive |
| CQ wait 减 authority 已计时区间 | 322.857 s | 112.38 ms | 69.0% |

因此 client transport 的 81% 以上位于 SQ publication、SQ detection、CQ detection 和完成
publication 一带，而不是 dispatcher backend。语义计时也一致：metadata lookup 约
149 ms/call，read-snapshot acquire 约 153 ms/call，release 约 165 ms/call；它们共享同一个
CXL lane 往返下限。

当前 lane 的每次请求在下列位置重复访问 shared cursor：

```text
client submit:
  read sq_produced + read cq_consumed + write body + write SQE + publish sq_produced

authority poll:
  read client_ready + read sq_consumed + read sq_produced
  + read cq_produced + read cq_consumed + read SQE + read body

authority complete:
  read sq_consumed + read cq_produced + read cq_consumed
  + write response + write CQE + publish cq_produced + publish sq_consumed

client poll/consume:
  repeatedly read cq_consumed + cq_produced
  + read CQE + read SQE + read response + publish cq_consumed
```

SPSC 定义已经规定每个 cursor 只有一个 writer。上述多个 read 读取的是本端刚刚发布或本端
按顺序推进的值；它们不是新的跨端信息。

## 3. 方案比较

### 方案 A：调整 spin/sleep

可能改变尾延迟，但不能减少 shared cacheline 工作量；在 QEMU 功能模型上还可能用空轮询抢占
persistence fence。它只是调参，不能解释或保证 20% 收益，拒绝作为第一轮。

### 方案 B：SPSC lane-owned cursor（采用）

每个单写者在本机 DRAM 保存自己拥有的 sequence，fast path 只 acquire-load 对端的
publication word。只有容量边界才刷新对端 consumed cursor。ABI 与持久化语义不变，改动被
限制在 lane 组件，并覆盖全部 serving opcode。

### 方案 C：直接实现 CXL metadata direct-read 与 PROVISIONAL OFD pin

它能删除 read/stat/open 的完整远程命令，理论收益最大；但同时涉及 namespace root、inode
identity、OFD lifetime、QSBR/reclamation 与 recovery。它是下一轮核心候选，不与本轮混改，
否则首个收益无法归因且回滚面过大。

## 4. Cursor 所有权模型

共享 ABI 保持四个单写者 sequence：

| shared sequence | 唯一 writer | reader |
|---|---|---|
| `sq_produced` | client | authority |
| `sq_consumed` | authority | client（仅容量/证据） |
| `cq_produced` | authority | client |
| `cq_consumed` | client | authority（仅容量/retire） |

本机 shadow 不是恢复 authority，只是当前 `(format_generation, session_generation,
lane_generation)` 下的运行时派生状态。lane open 时读取并验证 shared sequences；generation
改变、顺序不可能、active reattach 或任何协议错误都 fail closed，不能猜测 cursor。

### 4.1 Client local state

```text
ClientProducerState {
    next_sq_sequence
    submitted_identity[depth]
}

ClientConsumerState {
    next_cq_sequence
}
```

- `submit` 使用 `next_sq_sequence`，正常 fast path 不读 shared `sq_produced` 或
  `cq_consumed`；
- client 同时拥有 SQ producer 与 CQ consumer；用
  `next_sq_sequence - next_cq_sequence` 在本机证明 slot 容量，不需要读取 shared
  `sq_consumed`。拥塞只产生 backpressure/等待，不改变 POSIX errno；
- 每个 slot 在本机记录 `(request_id, op_id, absolute_sequence)`，consume 时不再回读 shared
  SQE 来确认 identity；
- `poll_completion` 只 acquire-load peer-owned `cq_produced`。观察到推进后读取 CQE/response，
  与本机 identity 比较，再 release-store `cq_consumed`。

### 4.2 Authority local state

```text
AuthorityConsumerState {
    client_ready_seen
    next_sq_sequence
}

AuthorityProducerState {
    next_cq_sequence
    cached_cq_consumed
}
```

- `client_ready` 只在 false -> true 前读取；一旦在当前 generation 看到 READY 就永久 latch，
  retirement 由 management state/generation 完成，不能把普通内存值回退当作撤销；
- idle `poll_request` 只 acquire-load peer-owned `sq_produced`；
- 观察到推进后，使用 local `next_sq_sequence` 读取对应 SQE/body；
- completion 使用 local `next_cq_sequence` 与 pending sequence。只有 CQ 可能满时才刷新
  `cq_consumed`；
- response/CQE 完成后依次 release-publish `cq_produced` 与 `sq_consumed`。两者仍保留为共享
  evidence、capacity 与 retire/grace 边界。

## 5. 正确性不变量

1. local shadow 绑定完整 format/session/lane generation，不能跨 generation 继承。
2. 任一 sequence 必须单调且差值不超过 depth；overflow、倒退或 hole 立即返回协议错误。
3. request body/SQE stores happens-before `sq_produced` release；authority 由 acquire 观察。
4. response/CQE stores happens-before `cq_produced` release；client 由 acquire 观察。
5. slot 在对应 peer consumed sequence 推进前不得复用；timeout 不推进 cursor、不释放 request、
   不退休 lane。
6. `request_id` 与 `op_id` 继续分别校验；本机 identity table 只替代冗余 shared SQE read，不能
   合并两种 identity。
7. clean retirement 仍要求 producer/consumer 四个 shared sequence 闭合及双方确认；local
   shadow 不能签发 retirement。
8. recovery、takeover、allocator reuse 只接受原有 durable/certificate authority；local shadow
   丢失只允许重新 bootstrap 或 fail closed。
9. shared sequence snapshot 与 timing evidence 仍从 CXL region 读取，不能由 local shadow伪造。
10. 本轮不改变 visibility/durability、completion persistence serialization 或 namespace 行为。

## 6. 可观测闭环

性能判定和诊断分离：

- `Off` paired runs 决定吞吐接受；
- diagnostic run 记录每 lane 的：peer publication loads、self-cursor shared loads、capacity
  refreshes、ready loads、SQE rereads、empty polls、requests/completions；
- 这些计数写本机 DRAM，结束时随现有 evidence 导出，不为计数增加 CXL access；
- candidate 的正常单 outstanding workload 必须出现：

```text
self_cursor_shared_loads/request ~= 0
sq_capacity_refreshes = 0
cq_capacity_refreshes = 0
sqe_identity_rereads = 0
ready_loads/lane = 1 + bounded bootstrap races
balanced shared sequences = true
```

若吞吐提升但这些结构计数未下降，结果标记 `INCONCLUSIVE`，不能归因给本设计。

## 7. 性能门禁

首轮 primary 是固定工作量 `2C1S metadata-smoke` 的 `mdtest-hard-read` kIOPS；它包含大量
open/read/close 控制往返且不把 payload persistence 混入主因。完整 `2C1S tiny` 是正确性与全
phase protected gate。

至少五组 Latin-square/交替顺序的 baseline/candidate paired runs：

```text
rMAD = 1.4826 * MAD / median
primary improvement > max(20%, 2 * rMAD)
protected median regression <= 3%
```

protected 指标包括 tiny 全 phase completion、verifier、所有 CXL-only 证据、IOR easy/hard
write/read、metadata create/stat/delete、request count 和 durability counters。若 simulator/QEMU
发生独立平台失败，必须有明确平台证据才可排除，并补同位次 run；不得修改平台来让候选通过。

通过 2C1S 后依次跑 4C1S、6C1S，最后 10C1S。扩展只验证同一算法，不允许按 client 数特判。

## 8. 非目标

- 不修改 QEMU、CXLMemSim、Linux、固件、CXL capability 或 persistence provider；
- 不改变 polling sleep、vCPU 数、cache 大小、BI 行为或模拟器协议；
- 不改变 SQE/CQE 字段、opcode、region offset 或 endian；
- 不实现 direct metadata、PROVISIONAL pin、V-before-D、batch commit 或 MPI；
- 不用 IO500 path、phase、文件名、3901 B 大小或 client 数触发 fast path；
- 不提交本设计文档；代码只有在性能与正确性门禁通过后才提交。
