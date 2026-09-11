# LegoFS Provisional Open Pin Design

状态：实现完成；tiny changed-path gate 通过；性能门禁因高方差转入 metadata-smoke 竞态审计

日期：2026-08-31

## 问题

2C1S tiny 一次正确运行产生 2,873 个 CXL commands，其中：

| opcode | commands | share |
|---|---:|---:|
| `READ_LIFECYCLE_METADATA` | 435 | 15.1% |
| `OPEN_PATH` | 434 | 15.1% |
| `LIFECYCLE_ACQUIRE_READ_SNAPSHOT` | 204 | 7.1% |
| `CLOSE_PATH` | 422 | 14.7% |
| `LIFECYCLE_RELEASE_READ_SNAPSHOT` | 210 | 7.3% |

client 每个 command 的 SQ publish + CQ wait 约 151.6 ms，而 authority backend 约 13.0 ms。
cursor cache 与 timer-free poll 两个反例已经分别只有 0.18% 改善和 11.1% 退化；继续优化单次
command 的边角成本不符合 20% 门禁。

## 方案选择

### A. client metadata cache

会把 namespace invalidation、rename/hardlink、跨 authority identity 与 recovery 一次性引入，拒绝
作为当前 vertical slice。

### B. 异步延迟 close

虽能减少 commands，但 close 必须及时释放 record/OFD locks；单纯延迟会改变 POSIX 可见语义，拒绝。

### C. 现有 authority 内融合 lookup + snapshot + provisional OFD pin（采用）

新增一个 CXL serving opcode。对本 authority 的普通 regular existing file，它在一次 authority dispatch
内完成：

```text
read lifecycle metadata + optional read snapshot
    -> revalidate current name -> same local inode under namespace lock
    -> install (owner, ofd_id, FileId) open pin
    -> return metadata/range/snapshot + pin proof
```

它不直接读取 CXL metadata root，也不改变 durable format；只是把已经存在的三个 authority 操作收敛
成一个 command。它是完整 direct metadata/PROVISIONAL pin 设计之前的最小正确 vertical slice，并从
第一天经过真实 syscall 和 IO500。

## 正确性

1. `ofd_id != 0`，pin 绑定 owner、path 与 local FileId；fd 后续仍按 FileId，不按 path。
2. metadata/snapshot 准备后必须在 namespace lock 下重新读取当前 path，并验证仍是同一个 local inode、
   `nlink > 0`、regular file；只有该点发布 pin，作为 open linearization point。
3. revalidation 失败时不得 pin；已取得 snapshot 必须释放/撤销后返回 retry/not-found，不能泄漏 lease。
4. remote-home dentry、directory、symlink、missing path 返回 `pinned=false`，client 继续走原有 CXL opcode
   组合；不走 TCP fallback。
5. client 只有在 response 的 FileId 与 metadata identity、authority、generation 全部验证后才接受 pin。
6. response 到达后 client 发生本地失败时，必须用原有 `ClosePath(FileId)` 补偿；timeout 不能假定
   pin 未发生。
7. O_CREAT miss、O_EXCL、O_TRUNC、rename/hardlink、unlink-open 和 dup/fork 语义保持原路径；
   `O_CREAT` 和显式 directory open 不进入 fused admission。
8. recovery authority、V/D、WAL、allocator 和 CXL ABI layout 不变；只增加 fixed-width opcode/codec
   variant，仍走现有 SQ/CQ。

后续同一 vertical slice 增加了单 authority、实际持有 read snapshot 的 close fusion：client 先撤销
本地 mapping，再以一个 CXL command 按原语义顺序完成 OFD close 与 snapshot release。没有 snapshot
的 write/create close、directory 和 multi-authority 路径保持原命令；因此 write/create 不应为 read
优化付费。

## 性能假设与门禁

对 IO500 existing regular read open，command 数由：

```text
metadata lookup + open pin + (often) snapshot acquire
```

降为一个。`2C1S tiny` 的一秒 stonewall 只用于 changed-path/correctness，不作为性能样本。这个
metadata/open/close increment 的 primary 是固定工作量 `2C1S metadata-smoke` 的
`mdtest-hard-read` kIOPS。快速 pilot 只运行 32 files/rank 的 hard-write 前置与 hard-read；tiny 保留
全 syscall/phase 正确性覆盖。预期每个 read-open 删除两个 legacy commands，并要求：

- 每个 pair 定义 `g_i = ln(candidate_i / baseline_i)`；primary 的
  `exp(median(g_i))-1 > 20%`，且 `median(g_i) > 2 * 1.4826 * MAD(g_i)`；
- metadata-smoke 其余受保护 phase 的 paired median regression `<=3%`；
- 至少四个 primary pair 为正；任一单 pair 出现无法由工作量、平台失败或已定位机制解释的
  `>10%` protected regression，都先触发竞态审计，不能由中位数掩盖；
- fused success count 与被删除的 legacy open/snapshot commands 能对应；
- shared sequence、verifier、zero post-ready TCP/fallback、persistence counters 全通过。

同一 payload 用 `legacy_split/fused_pin` 临时 selector。实验使用漏斗，而不是一开始批量运行：

1. unit/equivalence 与 command-count probe；
2. 一次 fused `2C1S tiny` changed-path gate；
3. 一对 metadata-smoke pilot；primary 没有明显 `>20%` 正信号就停止；
4. 扩到三对；只有 effect 同号、工作量匹配且无竞态信号才扩到总计五对；
5. 五对通过后才做 4C1S/6C1S scale 与 final fixed-selector gate。

每个 performance pair 在算分前必须先过可比性/竞态门禁：相同 payload、配置和完成工作向量；
per-rank 完成量匹配；SQE/CQE、open pin/snapshot lease、mapping 和 V/D 全部闭合；无 timeout、fallback、
protocol error 或未解释的 rank skew。固定工作量下 `rMAD >10%`、效果反复换符号或 wait/tail 出现
多峰时，分类为 `INCONCLUSIVE_RACE`，立即用 Aggregate/Sampled/perf 定位；不得继续堆样本试图
平均掉竞争态。tiny 的 IOR 完成量离散和高 rMAD 不再进入本 increment 的性能接受条件。

2026-08-31 的五对 tiny 只作为诊断证据：primary 从 `0.002343` 提高到 `0.003550 kIOPS`
（`+51.52%`），每轮 commands 从约 `2873` 降到 `2453`，但短 IOR phase rMAD 达 `21%--88%`，
独立中位数与 paired delta 甚至换符号。因此它证明 changed path 和显著潜力，不构成性能接受。
不调整 QEMU、CXLMemSim 或硬件模型。
