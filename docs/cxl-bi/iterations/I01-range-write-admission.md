# I01：同范围写入准入

状态：`ACCEPTED`
日期：2026-08-15
对应问题：P19

## 1. 结论

本轮已接受为下一轮基线。

- 2C1S 从首个 `disjoint-write` 失败变为五类场景全部通过。
- 首个场景的 write operation 从 65 个降为 2 个，`range_conflict` 从 64 次降为 0。
- 普通 POSIX write 不再预读 range generation，也不再进行 64 次 `yield_now` 忙重试。
- 同一 logical range 由服务端 FIFO 排队；不同 exact range 不共享该队列。
- 1C1S 最终候选连续三次通过，没有发现明显性能回归或数据路径回退。

本轮解决的是 blocking write 的可靠 completion 和控制放大，不是最终粒度设计。两个应用层不重叠、
但落入同一 1 MiB logical range 的 write 仍会串行；page/delta 与 backing extent 的分离留给后续迭代。

## 2. 基线与主假设

失败基线：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T181831.554882Z-575295/result.json
```

基线中 C0 写 `[0, 32768)`、C1 写 `[32768, 65536)`，两者都被规范化为
`[0, 1048576)`。输家在约 8.08 s 内耗尽 64 次冲突重试并返回 `EAGAIN`；赢家随后因对端未到达
barrier 而失败。

主假设：

> 普通 blocking write 使用一个稳定 op-id，在服务端按 exact logical range 等待当前 writer 完成，
> 可以把失败路径的 65 个 operation 收敛为两个成功 operation，同时不改变显式乐观并发接口、
> publish 顺序和 durability 顺序。

Primary metric 是首个 2C1S case 的 operation/conflict 数和完成状态。1C1S wall time、fallback、BI
错误、未完成状态和残留进程是 protected metrics。

## 3. 设计与实现

### 3.1 协议语义

新增 `LifecycleWritePrecondition::CurrentRange`：

- 表示 POSIX blocking write 在获得服务端准入时使用当前 generation；
- 仅该模式等待 FIFO admission；
- 现有 `LayoutEpoch` 和 `RangeGeneration` 保持立即成功或冲突，继续服务显式乐观并发和协议测试；
- 新枚举值追加在 wire enum 尾部，不改变旧 variant 的 bincode index。

服务端 admission key 为 `(file_id, LogicalRange)`。等待发生在 async executor 上、进入单一 lifecycle
storage worker 之前，因此等待者不会阻塞当前 owner 的 persist/publish。permit 从 reserve 持有到 operation
终态；publish、终态 replay、owner cleanup、truncate 和 unlink 都会释放相应 permit。

客户端普通 write 每个 piece 只分配一个 op-id，直接提交 `CurrentRange`。`Stale/Conflict/Retry` 若仍由
非队列冲突产生，则向应用返回 `EAGAIN`，不在客户端生成新的 durable rejected operation。

### 3.2 正确性点

- **排序点：** 服务端 FIFO admission 决定同一 exact range 的 writer 顺序。
- **可见性/线性化点：** 仍是 lifecycle `publish`，不是取得 queue permit。
- **durability point：** 保持 `data persist -> commit -> publish -> write success`；本轮未改变语义。
- **幂等键：** 原有 op-id；相同 owner/op-id/range 的重放不会等待自己。
- **client death：** `owner_died` 先终止或隔离 owner 状态，再释放 admission permit，唤醒后继 writer。
- **不变项：** logical range 粒度、COW、checksum、per-I/O mapping、BI 协议和 persistence provider 均未改。

修改文件：

- `legofs-common/src/lifecycle.rs`
- `legofs-client/src/lib.rs`
- `legofs-server/src/rpc.rs`

## 4. 本地与 host-level 验证

| 检查 | 结果 |
|---|---:|
| `cargo test -p legofs-common -p legofs-client -p legofs-server --lib` | 156 + 26 + 37 通过，2 ignored |
| `cargo test -p legofs-server --test lifecycle_multiclient_history` | 3/3 通过 |
| FIFO、同 op replay、owner cleanup、idle gate 回收 | 通过 |
| 正常 release 与 owner death 的 teardown 区分 | 通过 |
| `cargo fmt --all` / `git diff --check` | 通过 |

显式 generation 的 multiclient history 仍保持原来的 immediate-conflict 语义，证明本轮没有用队列掩盖
低层 optimistic concurrency contract。

## 5. 1C1S 前后对比

基线结果：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs/
  20260814T191341.431600Z-619169/result.json
```

最终候选使用同一 build，结果为：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs/
  20260814T193356.644736Z-652639/result.json
  20260814T193523.769149Z-653007/result.json
  20260814T193837.902461Z-653948/result.json
```

| 指标 | 基线 | 候选 3 次 | 候选中位数 | 相对基线 |
|---|---:|---:|---:|---:|
| 64 KiB write | 13.707802 s | 13.143871 / 13.571919 / 13.230473 s | 13.230473 s | -3.48% |
| 64 KiB read | 4.945072 s | 4.963665 / 5.011532 / 4.618243 s | 4.963665 s | +0.38% |

基线只有一个同配置样本，因此不能据此宣称统计显著加速。候选三次均通过；direct write/read 仍分别为
1 op，Blob、staging、legacy、timeout、protocol/delivery/server-copy failure、active binding 和残留进程均为
0。基线 binary 在候选增量重建后未保留，不能追加交错基线样本；旧 `result.json` 和日志保持不变。
结论限定为：没有发现明显 1C1S 回归，确定性收益来自下面的控制工作量下降。

## 6. 2C1S 前后对比

最终候选结果：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T192943.928743Z-651594/result.json
```

| 指标 | 基线 | 候选 |
|---|---:|---:|
| 总体状态 | 首个 case 失败 | 通过 |
| 完整 client-case 结果 | 0 | 9/9 |
| 首个 case write operation | 65 | 2 |
| 首个 case `reserve_rejected/range_conflict` | 64 | 0 |
| 首个 case | loser 约 8.08 s 后 `EAGAIN` | 两个 client 35.830 s 内完成 |
| client death evidence | 未运行到该 gate | `owner_teardowns=1` |
| timeout / protocol / delivery / server-copy failure | 未形成完整统计 | 0 / 0 / 0 / 0 |
| 结束时 pending op / active read lease / quarantine | 未形成完整统计 | 0 / 0 / 0 |
| owned process residue | 0 | 0 |

候选五类 case 耗时：

| case | 时间 |
|---|---:|
| disjoint-write | 35.830 s |
| same-range | 33.037 s |
| writer-reader-handoff | 21.861 s |
| shared-read | 20.902 s |
| client-crash | 43.099 s |

所有 case 都做精确 byte-pattern 检查。BI 最终统计为 344,064 次 snoop send、344,064 次 model ACK、
220,160 次 dirty completion，且没有 timeout、protocol error、delivery failure 或 active binding。结果仍是
`functional_model_only=true`，不代表真实介质掉电持久性或物理硬件性能。

## 7. 运行中发现并解决的问题

第一次候选 2C1S 已通过五类应用操作，但 runner 因 lifecycle-direct 连接没有
`owner_teardowns` 证据而失败。根因、修复和复验见：

[`../issues/I01-lifecycle-owner-teardown.md`](../issues/I01-lifecycle-owner-teardown.md)

该问题没有通过放宽 runner 解决；服务端现在区分显式 graceful release 与未释放连接断开，并在后者
执行 owner cleanup 后记录一次 teardown。

## 8. 接受决定与遗留问题

接受理由：

1. 2C1S correctness 从不可完成变为全部适用 case 通过；
2. 首用例 operation 数 65 -> 2，下降 96.9%，冲突终态 64 -> 0；
3. 没有新增客户端轮询、sleep、全局锁或 fallback；
4. persist/publish、lost-reply replay 和显式 generation contract 未被放松；
5. 1C1S protected metrics 没有显示明显回归。

仍未解决：

- 应用层相邻非重叠 write 仍因 1 MiB canonical range 发生 false conflict，并被串行执行；
- 普通 write 仍有多次串行 lifecycle RPC、per-I/O mmap/munmap、完整 range checksum 和逐 write persist；
- 现有 wall time 受 QEMU/TCG 与同步 proof trace 主导，下一轮应优先记录并减少结构性工作量。

因此 I01 关闭 P19 的忙重试/可靠 completion 子问题，但不关闭 semantic interval、page/delta 和
backing extent 分离问题。
