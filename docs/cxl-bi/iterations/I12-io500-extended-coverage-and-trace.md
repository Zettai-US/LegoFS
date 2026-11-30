# I12：IO500 extended 全 phase 覆盖与 trace 热路径去同步

状态：`ACCEPTED`（本地 x86-64 file-backed 优化基线；正式 IO500 与 BI guest 复测待执行）
日期：2026-08-15
对应问题：P07、P11、P13

## 1. 本轮结论

本轮先把 IO500 ISC26 `extended` 模式的 22 个输出 phase 全部纳入同一个 2-rank runner，再按实际
syscall census 修复缺口。完整 workload 暴露的主瓶颈不是新的 coherence 状态，而是每条诊断 trace
都执行一次 `fsync`。trace 不是恢复 authority；正常性能运行现在保留全部 JSONL 事件和逐事件
`flush`，但不再逐事件持久化。只有会主动结束进程的 destructive failpoint 模式继续逐事件 `fsync`。

该修改没有改变 data persist、lifecycle state log、metadata WAL、commit 或 publication ordering。
主工作量指标从“一条 trace 一个 barrier”降为零；三个 candidate 样本的短时 `SCORE` 中位数相对一个
完整 pre-change 样本提高 155.3%，`SCOREX` 提高 167.8%。这只是同机一秒诊断结果，不是正式 IO500
成绩；pre-change 只有一个完整样本，逐 phase 性能结论仍需用 30 秒以上交错 A/B 复核。

## 2. 覆盖范围

新增固定配置 [`scripts/lifecycle-io500-all-bounded.ini`](../../../scripts/lifecycle-io500-all-bounded.ini)，
以 `--mode=extended` 运行以下 22 个输出 phase：

```text
ior-easy-write             ior-rnd4K-write
mdtest-easy-write          ior-rnd1MB-write
mdworkbench-create         find-easy
ior-hard-write             mdtest-hard-write
find                       ior-rnd4K-read
ior-rnd1MB-read            find-hard
mdworkbench-bench          ior-easy-read
mdtest-easy-stat           ior-hard-read
mdtest-hard-stat           mdworkbench-delete
mdtest-easy-delete         mdtest-hard-read
mdtest-hard-delete         ior-rnd4K-easy-read
```

一秒 stonewall、64 MiB IOR block 和有界 object count 是容量受控的开发配置。runner 要求 22 个 section
逐项存在；少一项即拒绝。`IOR -R`、MDTest `-X/-Y`、随机 4 KiB/1 MiB、MDWorkbench 和三类 find
均未删除。

最终覆盖运行：

```text
.cxl-bi-runs/I12-call-coverage-r1-bundle/result.json
```

它完成 2 MPI rank、22/22 phase，并对实际 LegoFS-owned syscall 得到以下 handled 计数：

| syscall | handled | syscall | handled |
|---|---:|---|---:|
| `read` | 8,716 | `write` | 248 |
| `close` | 350 | `fstat` | 46 |
| `lseek` | 8,964 | `access` | 7 |
| `fsync` | 8 | `sync` | 4 |
| `mkdir` | 33 | `rmdir` | 33 |
| `unlink` | 199 | `statfs` | 16 |
| `getdents64` | 80 | `openat` | 356 |
| `newfstatat` | 182 | libc `realpath` | 6 |

`access` 的 9 次和 `newfstatat` 的 10 次 rejected 是应用的负向存在性探测；所有进程合计
`forbidden_legofs_forward=0`。runner 现在把上述调用设为 extended workload 的硬门槛，并要求每个 rank
都有 read/write/sync/close/unlink 活动。rename、truncate、link、symlink、chmod/chown 和 application
`mmap` 不是本版 IO500 这些 phase 的实际接口，不能伪造成“已由 IO500 覆盖”；它们继续由定向 POSIX、
namespace 和 lifecycle 单元/集成测试负责。

## 3. 迭代中发现并解决的问题

### 3.1 pfind 的 Fortify `realpath` 绕过 syscall hook

首个全 phase 运行在 `find-easy` 失败。目录和 metadata 已存在，根因是 pfind 动态链接
`__realpath_chk@GLIBC_2.4`。`realpath` 是 libc 路径解析 helper，不等价于一个可以由 syscall dispatcher
完整接管的 syscall；它因此在 host filesystem 上解析虚拟 LegoFS 子目录并返回不存在。

修复没有创建 host shadow directory：

- client 按 LegoFS metadata 逐组件 canonicalize，处理 `.`、`..`、中间目录、绝对/相对 symlink 和
  40-link 上限；
- intercept 同时导出 `realpath` 与 `__realpath_chk`，非 LegoFS path 继续调用下一层 libc；
- GNU `resolved_path == NULL` 分配和 Fortify buffer capacity 均被显式处理；
- pfind 的每 rank、每 find phase 调用计入 `realpath_ops`，最终为 `3 * 2 = 6`。

这一步的目的不是重复拦 syscall，而是补上 pfind 实际使用的 library ABI，使它看到同一个 LegoFS
namespace。

### 3.2 旧 syscall census 只证明“进入 hook”，没有证明各接口真的被 workload 使用

runner 现在聚合每个 syscall number/name 的 handled、rejected、non-LegoFS forward 和 forbidden-LegoFS
forward，结果写入 `result.json.posix_path.syscalls`。旧 x86 路径 syscall 也获得稳定名称，不再只显示
`syscall_N`。缺少任一 extended 必需调用、任一 LegoFS-owned forward、任一 rank 无实际活动，运行都
fail closed。

### 3.3 诊断 trace 的逐事件 `fsync` 成为全 workload 串行点

pre-change 完整运行只有 186 个 lifecycle write operation，却写出 2,361 条 trace；旧实现对每条事件
`flush + fsync`。一次 write 会经过 reserve、prepare、grant、store、persist、commit、publish 等多个
事件，因此证明设施把一个语义操作放大成十余个同步存储 barrier。

最小修改是区分 authority：

```text
normal performance run:
  every event -> append JSONL -> flush
  trace barrier = 0

destructive process-exit failpoint run:
  every event -> append JSONL -> flush -> fsync
  trace barrier = event count

authoritative state:
  data persist/state-log/WAL barriers unchanged in both modes
```

新增 `trace_events`、`trace_barriers`、`trace_durable` 审计字段。runner 要求普通性能运行
`trace_events > 0`、`trace_barriers == 0`、`trace_durable == false`，并要求 server audit 的事件数与实际
JSONL 行数精确相等。进程退出 failpoint 测试则继续验证 durable trace。

## 4. 正确性与 persistency 结果

最终覆盖运行满足：

- runner verdict 为 `accepted`，IO500 程序路径和 22 个 section 完整；
- trace audit 与文件均为 3,141 个事件，248 个 operation 全部 publish；
- authoritative state log 有 2,795 次 append、1,555 次 barrier、10 次 checkpoint；没有删除任何
  state/data durability barrier；
- `pending_operations=0`、`active_read_leases=0`、`quarantined_extents=0`、
  `reusable_extents=0`；
- payload checksum scans/bytes 均为 0；IOR/MDTest 自身的数据 oracle 保留；
- direct-read acquire/data-map/release 均为 230，严格配平；cache hit ratio 为 97.361%；
- `forbidden_legofs_forward=0`，没有 RAS/EDAC 增量，server、MPI 和 owned run process 全部清理；
- 全量 `cargo test --workspace` 通过；Python runner/tool tests 128/128 通过。

248 个 direct-mapped extent 在 workload 删除后处于 retired、不可复用状态。这是 I11/P06 的保守
lifetime guard，不是本轮新泄漏；它再次说明后续必须以 BI revoke completion + live-host epoch 完成
安全 reuse，不能用超时释放。

## 5. 前后性能

pre-change 完整样本：

```text
.cxl-bi-runs/I12-all-coverage-r3-bundle/result.json
```

candidate 三个性能样本：

```text
.cxl-bi-runs/I12-trace-buffered-r1-bundle/result.json
.cxl-bi-runs/I12-trace-buffered-r2-bundle/result.json
.cxl-bi-runs/I12-trace-buffered-r3-bundle/result.json
```

下表为原生 phase score；IOR 单位为 GiB/s，metadata/find 单位为 kIOPS。after 是三个 candidate 的
中位数。`find*` 标记为 `†`，原因见第 6 节。

| phase | before | after median | 变化 |
|---|---:|---:|---:|
| IOR easy write | 0.007225 | 0.022601 | +212.8% |
| IOR random 4 KiB write | 0.000048 | 0.000126 | +162.5% |
| MDTest easy write | 0.039618 | 0.034471 | -13.0% |
| IOR random 1 MiB write | 0.014140 | 0.030164 | +113.3% |
| MDWorkbench create | 0.013081 | 0.021140 | +61.6% |
| find easy `†` | 2.579217 | 2.345589 | -9.1% |
| IOR hard write | 0.000414 | 0.000834 | +101.4% |
| MDTest hard write | 0.006777 | 0.011149 | +64.5% |
| find `†` | 4.304269 | 4.678142 | +8.7% |
| IOR random 4 KiB read | 0.000381 | 0.008291 | +2,076.1% |
| IOR random 1 MiB read | 0.096309 | 1.072590 | +1,013.7% |
| find hard `†` | 1.225506 | 0.942979 | -23.1% |
| MDWorkbench bench | 0.024943 | 0.043978 | +76.3% |
| IOR easy read | 0.083999 | 0.589098 | +601.3% |
| MDTest easy stat | 4.403469 | 4.244929 | -3.6% |
| IOR hard read | 0.008039 | 0.061327 | +662.9% |
| MDTest hard stat | 3.809540 | 3.729007 | -2.1% |
| MDWorkbench delete | 0.044452 | 0.062107 | +39.7% |
| MDTest easy delete | 0.042351 | 0.053786 | +27.0% |
| MDTest hard read | 0.077094 | 0.672398 | +772.2% |
| MDTest hard delete | 0.031613 | 0.048720 | +54.1% |
| IOR random 4 KiB easy read | 0.027818 | 0.031965 | +14.9% |
| aggregate SCORE | 0.036060 | 0.092072 | +155.3% |
| aggregate SCOREX | 0.030526 | 0.081744 | +167.8% |

固定工作量 wall time 也显示相同方向：MDWorkbench create 从 4.5971 s 降到 2.8530 s，bench 从
13.6419 s 降到 6.9061 s，IOR easy read 从 0.1421 s 降到 0.0452 s，hard read 从 0.0674 s 降到
0.0167 s。stonewall write phase 会在同一秒内完成不同操作数，不能只比较其总 `t_delta`。

MDTest easy write 的 -13.0% 不能隐藏：before 只有一个完整样本，且一秒 stonewall 下 candidate 完成
的实际对象数不同；它目前是 `INCONCLUSIVE` protected metric，不把它解释成 trace 修改的确定回退。
正式接受 IO500 性能结论前，必须在匹配命中的长配置上做至少五组交错 A/B，并报告 MAD。当前接受的
是删除 2,361 次非权威同步 barrier 的设计和本地基线更新，不是对每个 phase 都声称加速。

## 6. find 边界

三个 pfind phase 已实际执行 `realpath`、`openat/newfstatat`、`getdents64` 并完成目录遍历。最终样本
分别扫描 56、119、18 个文件，但一秒 stonewall 只创建了低编号文件，IO500 的 `*01*` 条件没有命中，
所以 `found=0` 并被 verifier 正确标记 INVALID。不能改 predicate、伪造文件或把这些 score 当有效 find
性能。

下一次正式 A/B 应把 stonewall 提升到该版本要求的至少 30 秒，使 find predicate 有命中，再比较
hash-sharded directory 或 scan layout。在此之前，本轮只声称 pfind 接口和遍历路径已覆盖。

## 7. 决策与下一轮

本轮修改符合奥卡姆剃刀：没有新建第二套 log、没有改变 filesystem consistency unit，也没有放松
persist-before-publish；只删除了不属于 recovery protocol 的重复同步。普通运行少一个全局串行
barrier/event，destructive crash proof 保留原行为。

下一轮按实测证据优先处理 authoritative state log：最终 248 个 write 产生 2,795 个 full-state frame、
102,383,263 B log 和 1,555 个 barrier。正确方向是 operation delta/redo record + captured-target group
commit，而不是关闭 `fsync` 或降低 durable 语义。之后再处理 47,008 B/3,901 B 对 1 MiB COW 的
semantic/backing granularity 放大。两项都必须用本轮 22-phase coverage gate 防止只优化 easy/hard
子集。
