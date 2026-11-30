# LegoFS Provisional Open Pin Implementation Plan

> 按 syscall→client→fixed codec→authority→现有 metadata/lifecycle/open set 的纵向路径实现。文档不
> 提交，设计无需再次等待确认。

## 1. Contract 与失败测试

- 在 `legofs-common/fs_ops` 新增 bounded request/response 与独立 opcode；bump codec version。
- encode/decode golden、trailing/malformed、zero OFD、remote-home、symlink/directory/miss、stale
  revalidation 测试先行。
- response 明确携带 `open_pinned`，client 不根据“返回了 metadata”猜测 pin。

## 2. Authority provisional pin

- 复用现有 `read_lifecycle_metadata` 取得 metadata/range/optional snapshot。
- local regular candidate 在 namespace lock 下重读 path，验证 identity/nlink/type 后调用 OpenSet。
- revalidation 失败释放 snapshot；任何错误不留下 pin/lease。
- dispatcher 只调用该 server method；不引入 socket、后台线程或新 durable state。

## 3. CXL client/syscall 接线

- `ServingClient::Cxl` 暴露 fused call；Legacy 明确走旧路径。
- open_at 为一次 syscall 预分配 OFD identity；仅 fused response 证明 pin 后跳过 `OpenPath`。
- symlink/directory/miss/remote-home 保持原 CXL operations；本地后续失败执行 close compensation。
- 增加 fused attempt/success/fallback/compensation process-local counters并进入一次性 evidence。

## 4. 远端验证与接受

- Rust common/client/server/equivalence/open-unlink/rename tests；Python runner contract。
- 增量 payload build，平台 hashes 不变。
- 只跑一轮 2C1S tiny fused smoke，检查完整 phase、verifier、command mix、OFD/snapshot 释放、
  zero TCP；tiny 不是性能门禁。
- 先跑一对固定工作量 `2C1S metadata-smoke` split/fused pilot；pilot 只执行 32 files/rank 的
  `mdtest-hard-write -> mdtest-hard-read`，其余语义由 tiny 覆盖。只有 primary `>20%` 且
  work/counter 向量完全可比才扩到三对，再扩到总计五对。每对完成后立即分析，不预先排队十轮。
- 报告绝对 kIOPS、elapsed、每一对 log-ratio、paired median/MAD、command delta 与 ns/op；其余
  metadata-smoke phase 是 protected set。
- 在性能统计前运行 race gate：检查 per-rank work/skew、SQE=CQE、pin=snapshot release、零 residue、
  V=D、零 timeout/fallback/protocol error。固定工作量 `rMAD>10%`、效果换符号或长尾多峰时标记
  `INCONCLUSIVE_RACE`，停止扩样本并使用 Aggregate/Sampled/perf 定位。
- 任一 guest 在 measured interval 报 RCU stall、soft lockup 或 OOM 时 runner 必须立即终止并把样本标为
  `INCONCLUSIVE_RACE`。metadata pilot 的 write arena 精确为 32 slots/rank，只覆盖其 32-write 前置；
  tiny/score/product 仍使用 64-slot 默认，不能用 diagnostic 配置冒充最终 evidence。
- 通过 20% 门禁后删除 split selector，跑 2C1S/4C1S/6C1S，精确提交代码/测试/runner，不提交
  docs，不 push；失败则不提交并转 close fusion。

## 5. 快速反馈工作流

- 拒绝候选的快路径是 unit/equivalence -> command-count probe -> 单次 relevant-stage A/B；没有明显
  正信号时不启动多组 QEMU。
- 一次增量构建冻结 payload，selector 两侧不得重建；runner 每完成一对便执行 analyzer 并可早停。
- `run-only` 的新鲜 guest 启动保留为正式接受证据。若以后加入 guest 复用，只能用于诊断，必须先有
  namespace/allocator/lane/lease 全清与试验间状态隔离证明，不能用缓存污染的复用结果完成门禁。
- 分析工具输出 `PROMISING`、`REJECTED`、`INCONCLUSIVE_RACE`、`READY_FOR_CONFIRMATION`、
  `ACCEPTED`，禁止把“样本不足”和“竞态未解释”都归为继续盲跑。
