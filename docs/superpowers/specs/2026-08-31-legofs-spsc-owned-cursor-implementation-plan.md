# LegoFS SPSC Lane-Owned Cursor Optimization Implementation Plan

> 按纵向 slice 执行。设计无需再次向用户确认；每个门禁失败先归因，不能修改 QEMU、
> CXLMemSim、Linux、固件或硬件模型。文档保持未提交。候选只有在 `>20%` 门槛和正确性同时
> 通过后才提交，不推送。

**Goal:** 将 CXL SPSC serving fast path 收敛为每个方向一次 peer publication 观察，删除本端
cursor/readiness 的重复 CXL loads，并以 IO500 证明至少 20% 的主指标改善。

**Architecture:** shared 四 cursor 仍是跨 host ABI 与 recovery/retire evidence；当前
generation 内，每个唯一 writer 在本机 DRAM 维护 owned cursor 和 request identity ring。容量
边界才刷新 peer consumed cursor。性能使用 observer Off 配对，机制使用独立 diagnostic evidence。

**Spec:** `components/legofs/docs/superpowers/specs/2026-08-31-legofs-spsc-owned-cursor-design.md`

## Global constraints

1. 只修改 LegoFS lane/client/server 及必要测试/runner evidence；不修改任何 simulator/QEMU/
   Linux/firmware 文件。
2. 不改 fixed-width little-endian ABI、layout、opcode、persistence、namespace 或 lifecycle 语义。
3. timeout 不回收 request/lane；transport congestion 不返回普通文件 `EAGAIN`。
4. heavy build 和 QEMU 只在
   `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv` 执行；本地是唯一源码副本。
5. 每步先 unit/integration，再真实 2C1S。不得用直接进程 benchmark 替代 QEMU+CXL BI。
6. 性能接受至少五组 paired Off runs：primary
   `> max(20%, 2*rMAD)`，protected regression `<=3%`。
7. 失败候选回滚其 scoped code，不回滚或改写用户其他工作树改动。
8. 接受后只 stage 本轮代码、测试和必要 runner contract；不 stage docs，不 push。

## Task 0：冻结可复现 baseline 与操作账本

**Read/verify:**

- `legofs-client/src/cxl_serving.rs`
- `legofs-common/src/serving_transport/lane.rs`
- `legofs-server/src/cxl_serving.rs`
- `scripts/legofs_io500.py`

- [ ] 从现有 Off 产物导出每 request 的 SQ publish、CQ wait、authority queue/backend/publish 以及
  metadata lookup、snapshot acquire/release 的 ns/op 和百分比。
- [ ] 固定 payload/platform hashes、2C1S topology、CXL-only counters、IO500 config hashes。
- [ ] 补一个只读 analyzer/report，使后续每对 run 统一输出 GiB/s、kIOPS、elapsed、ns/op、
  rMAD 和 paired delta；不把 Aggregate 当 score。
- [ ] 运行当前代码的一个 fresh 2C1S tiny Off baseline；若不能复现完整 phase，停止并修 correctness，
  不开始优化。

## Task 1：先写 lane cursor 正反例测试

**Modify:**

- `legofs-common/tests/serving_transport.rs`
- `legofs-server/tests/cxl_authority_progress.rs`

- [ ] 测试空 lane open 后 local/shared cursor 一致。
- [ ] 测试多次 submit/complete/consume wrap-around，depth 边界不覆盖未消费 slot。
- [ ] 测试 capacity 只在 local cached bound 到达时刷新 peer consumed。
- [ ] 测试 CQE identity 与 local submitted identity 不同会 fail closed。
- [ ] 测试 generation mismatch、cursor 倒退、head-tail > depth、hole 和 stale reopen 被拒绝。
- [ ] 测试 timeout/cancel 不推进任何 shared 或 local cursor。
- [ ] 测试 clean retirement 仍只由四个 shared sequence 闭合授权。

预期：新测试先失败，现有 ABI encode/decode golden tests 不变。

## Task 2：实现 client-owned cursor vertical slice

**Modify:**

- `legofs-common/src/serving_transport/lane.rs`
- `legofs-client/src/cxl_serving.rs`
- relevant tests

- [ ] 在 `ClientLane` 初始化时读取一次 shared sequence snapshot，验证 generation 与 quiescent/
  supported attach state，构造 producer/consumer local state。
- [ ] `submit` 使用 local `next_sq_sequence`；仅容量边界 acquire-refresh `sq_consumed`。
- [ ] 预分配 depth-sized local identity ring；publish 前安装 identity，失败时保持可证明状态。
- [ ] `poll_completion` 正常空轮询只读 `cq_produced`；完成后用 local identity 校验 CQE，不回读 SQE。
- [ ] consume 成功后 release-store `cq_consumed` 并清除 local identity slot。
- [ ] 保持现有 call serialization、request_id/op_id 分离和 response decode。
- [ ] counters 记录 peer publication loads、capacity refresh、shared self-cursor load 和 identity reread。

Gate：common/client targeted tests、format/check、原有 serving integration 全通过。

## Task 3：实现 authority-owned cursor vertical slice

**Modify:**

- `legofs-common/src/serving_transport/lane.rs`
- `legofs-server/src/cxl_serving.rs`
- relevant tests

- [ ] `AuthorityLane` open 构造 local SQ consumer/CQ producer state。
- [ ] `client_ready` 在当前 generation 只执行 false -> true latch；未 READY 时保持 bounded poll。
- [ ] idle poll 只 acquire-load `sq_produced`；观察到 request 后按 local sequence 读取 SQE/body。
- [ ] completion 以 pending/local cursor 验证顺序；仅 CQ 可能满时刷新 `cq_consumed`。
- [ ] response/CQE 后 release-publish `cq_produced` 与 `sq_consumed`；任何错误不伪造 completion。
- [ ] 保持每 lane busy、全进程有界 dispatch permits、completion persistence guard 与 retirement
  顺序不变。

Gate：server progress/equivalence/recovery tests 全通过；shared sequence evidence仍等于 requests。

## Task 4：接入 A/B 与结构 evidence，不污染 score

**Modify only as needed:**

- `scripts/legofs_io500.py`
- `run-legofs-io500.sh`
- `guest/legofs_io500_init.sh`
- host contract tests

- [ ] 同一 payload 提供临时 `baseline`/`owned` algorithm selector，client 与 server 从同一只读
  boot config 取得；非法/不一致 fail before listener/CXL_READY。
- [ ] selector 只用于配对实验；accepted commit 前删除 baseline branch，再跑一次 final gate。
- [ ] result.json 记录 algorithm、结构 counters 与 manifest identity。
- [ ] verifier 检查 candidate fast-path counter 下降、四 cursor 闭合、post-ready TCP 为零。
- [ ] 不在每请求写 CXL telemetry；diagnostic counters 只在本机 DRAM，release-owner 边界一次导出。

Gate：Python contract tests 与 2C1S tiny baseline/owned 各一轮，均完整完成。

## Task 5：远端正确性和配对性能门禁

- [ ] 增量同步本地 LegoFS 源码；只重建 guest payload，`--jobs 64`，不重建 platform。
- [ ] 先跑 candidate 2C1S tiny Off，检查 verifier、所有 phase、balanced SQ/CQ、zero TCP/fallback。
- [ ] 跑 candidate 2C1S metadata-smoke diagnostic，确认结构 counters按假设下降。
- [ ] 至少五组 baseline/candidate 2C1S metadata-smoke Off pairs，交替顺序；primary 为
  `mdtest-hard-read` kIOPS。
- [ ] 至少五组 baseline/candidate 2C1S tiny Off pairs，protected 为所有完成 phase、GiB/s/kIOPS
  与 elapsed。
- [ ] analyzer 输出 median、MAD、rMAD、paired delta；不挑最好值。
- [ ] 若 primary 未超过 `max(20%, 2*rMAD)`，候选不接受；用 counters判断是 split、rejected 还是
  noise，不提交。
- [ ] 若通过，依次单轮 4C1S、6C1S tiny；出现 queue/tail 扩展异常则保持未接受并分析。

## Task 6：移除实验分支、最终验证和提交

- [ ] 删除 baseline selector 与旧算法，只保留 owned cursor；保留通用结构 counters和 analyzer。
- [ ] 重跑 targeted tests、Python tests、2C1S tiny Off。
- [ ] 跑至少一轮 10C1S tiny，证明更多 client 原则上受支持；资源不足只允许减少并行 build，不改算法。
- [ ] `git diff --check`，审查没有 simulator/QEMU/Linux/firmware diff。
- [ ] 只 stage 本轮 accepted code/tests/runner contract；明确排除所有 docs 和无关旧改动。
- [ ] 在 LegoFS subrepo 提交；若 superproject有本轮必要 runner改动，再提交精确文件和新 gitlink。
  不 push。
- [ ] 报告 commit、完整测试 labels、primary/protected median、rMAD、结构 counter delta、绝对
  GiB/s/kIOPS 和仍未解决的下一主瓶颈。

## 下一轮入口（本轮不实现）

若本轮接受，下一轮用已取得的 per-op 账本审计并实现：

```text
open(existing, RO)
  -> direct namespace/inode read under ServingGate/QSBR
  -> PROVISIONAL OFD pin
  -> first conflicting mutation materializes authority state
  -> uncontended read/close = 0 remote command
```

它必须单独设计并证明 rename/hardlink、inode home、reclamation、fork/dup 与 recovery；不得作为
本轮 cursor 修改的附带优化。
