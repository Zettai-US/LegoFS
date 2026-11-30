# IO500 建议与当前 LegoFS 实现的逐项核对

状态：I28 后滚动分析
日期：2026-08-16

## 1. 结论

建议的大方向成立：IO500 最有效的设计不是让多个 client 原地争用同一批 cache line，而是 private
write、immutable publication、分片 metadata，以及在 durability boundary 批量提交。

但当前 LegoFS 已经有 private COW candidate、generation、persist-before-publish、direct read/write、
clean-free extent 和 production checksum=0。现在再加一套泛化的“per-writer range log”会重复状态。
应继续演化现有 COW：把 semantic interval、visible/durable sequence 和 backing extent 分开，并按
IO500 的实际 syscall boundary 验证。

当前最准确的系统描述是：

```text
已有：per-open owner-private adaptive DAX COW -> exact-delta grouped durable commit -> immutable publish
     + all-size DAX payload / bounded immutable file read snapshot
     + coherent descriptor validation
缺少：range-aware multi-server placement -> backing segment suballocation -> V/D separation
```

IO500 的 `close()` 要求跨 client 可见且 durable，但实际 workload 还使用 IOR `-e`、MDTest `-Y` 和
应用数据验证。因此不能只实现“close-to-open”口号而忽略 `fsync/fdatasync/sync/syncfs`。

## 2. 当前实现事实

### 2.1 已有而不应重复实现

- writer 修改 unpublished candidate extent，不原地覆盖 published extent；
- publish 通过 file/range generation 切换 immutable layout；
- data persist 和 durable lifecycle commit 在 publication 之前；
- 同 range 使用稳定 op-id 和 FIFO admission，不再以固定次数忙重试；
- direct-write 只 acquire dirty cache lines，production payload checksum scans 为 0；
- direct-read 只复制请求 slice，不再扫描完整 generation；
- v6 pool 使用可变 physical extent，并为每个 backend slot 保留可重建的 64 B publication record；
- retired/direct-mapped extent 在没有硬件 revoke 证明时不复用。
- bounded file 在 open lifetime 只取得一个 immutable layout snapshot；各 range 仍按需 mmap 并从 DAX
  读取，不按 read 或 range 传 payload。超过 4,096 ranges 时回到已有 batched grant 慢路径。
- 所有普通 payload 都走 DAX；owner-private unpublished window 可原地累积，close/fsync 按 server
  grouped commit；Blob/staging/legacy 在 strict topology runs 中均为 0。
- completed trusted unmap 后，最后一个 reader 对应的 retired generation 可回收；不完整 release
  继续 fail closed。

因此，IOR hard 的 47,008 B 记录已经不会让两个 writer 原地修改同一 published physical cache line；
COW 避免了数据 line false sharing。I20 又把 medium canonical range 从 512 KiB 收敛到通用 16 KiB，
并在同 range group 中只复制旧数据补集和后续 writer 的 exact dirty spans。剩余问题是 range 仍是 admission、
publication 和 backing allocation 的共同单位，以及一个 shared file 的 ranges 仍全部落在一个 server。

### 2.2 仍然缺少

- 普通 `write()` 可在 fd-private window 累积，但 grouped commit 仍采用 `V == D`，尚未分离 visible
  sequence `V` 与 durable prefix `D`；
- fd 的 size/high-watermark 与 namespace commit 仍需进一步按 shard reduction；
- 普通 bounded read 已删除 per-POSIX-read RTT，但每个 process/file 仍有一个 server snapshot lease；
  application `MAP_SHARED`、进程失联后的强制回收和超大布局仍缺少 host epoch 与硬件 revoke；
- 3,901 B 小文件已降为 4 KiB DAX range，但仍是一对象一个 physical descriptor；缺少 packed DAX
  small-object segment 和 inline metadata/data record；
- directory、inode allocation 和 metadata WAL 尚未按 client/AG/name-hash shard 分区；
- find 仍通过普通 directory/inode 接口组合，没有 scan-optimized immutable attribute stream；
- lifecycle data 仍以 pathname 落到一个 server；单 shared file 不会跨 server range striping；
- ssd-stream 尚未校准 NAND miss latency，不能据此声称当前 file-backed 速度代表真实介质。

## 3. 对建议的逐项裁决

| 建议 | 当前判断 | 采取方式 | IO500 验证 |
|---|---|---|---|
| write 期间 private，close 时 persist+publish | 方向正确，但不能只看 close | 在现有 COW 上引入 V/D；write 发布 V，`fsync/close` 捕获 target 并推进 D；允许 IO500 profile 在 open lifetime 合并 | IOR `-e/-C/-Q/-R`、MDTest `-Y` |
| IOR easy whole-file ownership + contiguous extent | 有用 | file-per-rank 不需要 distributed conflict；按 open/batch 预留大 extent，size/high-watermark 在 close reduction | easy write/read |
| IOR hard per-writer range log | 不需要第二套 log | 已保留 owner-private DAX candidate，并以 exact dirty spans 合并同 range writer；后续让 backing segment 只负责布局和 suballocation | hard 47,008 B shared file |
| shared inode size 改 per-writer high watermark | 确实有用 | write 不更新共享 size；close/fsync 在 shard 内 reduction 后一次发布 | hard write、stat/read |
| MDTest easy per-client allocation domain | 确实有用 | 批量预留 inode ID、metadata log segment、extent/AG；create fast path 不碰 global allocator | easy create/stat/delete |
| MDTest hard hash-sharded directory | 确实有用 | ownership key 为 `(parent_inode, name_hash_shard)`；单名 create/update 一个 immutable delta | hard create/stat/delete、find |
| 3901 B inline object | 第一阶段已完成，packing 仍缺 | 已使用通用 4 KiB DAX class；下一步让一个 physical segment 容纳多个 immutable object，并把 attrs/payload 相邻布局 | hard write/read、descriptor pressure |
| find 使用 scan-optimized immutable metadata | 有用，晚于 namespace transaction | shard 内保留相邻的 name/type/size/mtime/object ref，readdir/find 顺序扫描；不能牺牲 rename/unlink snapshot semantics | find |
| random 4K 使用 device DRAM page cache/block path | 方向正确，但不能在 64 B TCP GETS 上叠预取 | host 侧统一 DAX；多 guest 共享 device-DRAM mapping，page/range grant 后直接访问，device 再做 4 KiB residency/coalesce | rnd4K easy read |
| PLP DRAM 是 close/fsync fast path | 硬件上正确，当前平台不能证明 | persistence contract 必须显式声明；file-backed 模型只验证调用链，不能声称掉电持久性 | fsync/close crash cuts |
| close-to-open coherence 足够 | 只适合命名明确的 IO500 profile | 普通 POSIX 仍维护 write 后的 coherent visibility；IO500 profile 可在 open lifetime 聚合，但 close 返回前必须 durable+published | cross-rank read after close |
| payload checksum 删除 | 已完成 | production direct path 保持 0；IO500 `-R/-X`、WAL frame integrity 与可选介质 CRC 分开 | 所有 IOR/MDTest data phase |

## 4. 从实际接口推导的目标状态机

### 4.1 Coherence/visibility

```text
OPEN_CLEAN
   |
   | write/pwrite: allocate private page/delta; no shared data line
   v
PRIVATE_DIRTY
   |
   | BI seal + generation validation
   v
VISIBLE_IMMUTABLE (V advances)
   |
   | another writer replaces same semantic range
   v
RETIRED --reader epoch/revoke--> RECLAIMABLE --sanitize--> CLEAN_FREE
```

关键点：cache line 是 BI unit；冲突 key 是 actual write interval/page；publication unit 是 immutable
page/extent descriptor；reuse unit 是 extent + reader epoch。三者不能继续都等同于 1 MiB range。

### 4.2 Persistency

```text
V = latest coherent visible sequence
D = latest crash-durable sequence

write():
  private data -> BI seal -> publish V -> return visible success

fsync/fdatasync/close(sync-on-close):
  capture target=V
  -> persist required data/deltas
  -> persist metadata/commit record
  -> advance D >= target
  -> return

sync/syncfs():
  capture per-shard targets
  -> drive/wait every D to its target
  -> return only when all are durable
```

当前实现是 `V == D` 的 durable-write profile。I09 已使 `sync/syncfs` 在这个 profile 下正确命中 LegoFS，
但下一阶段必须真的分开 V/D，而不是把 audit query 当成未来 group commit。

## 5. I09--I14 的实测结论

固定条件：IO500 ISC26 v2、POSIX API、2 MPI rank、1 physical host、x86-64 file-backed v4 pool、
direct read/write、1 秒 stonewall。结果按官方规则为 INVALID，只用于接口和相对性能。

I09 暴露两个 correctness 问题：旧 checker 不认识 direct-read 成功诊断；MDTest 的 `sync()` 被宿主内核
处理。两者均修复并 fail-closed 验证。I09 accepted 基线为：

```text
.cxl-bi-runs/I09-io500-baseline-v3-bundle/result.json
```

I10 根据 barrier counter 删除已持久化 `direct_mapped=true` 的重复写入。三次中位数：

| 读 phase | I09 | I10 | 变化 |
|---|---:|---:|---:|
| IOR easy read | 0.061184 GiB/s | 0.091623 GiB/s | +49.75% |
| IOR hard read | 0.002643 GiB/s | 0.003853 GiB/s | +45.78% |
| rnd4K easy read | 0.000238 GiB/s | 0.000352 GiB/s | +47.90% |
| MDTest hard read | 0.054936 kIOPS | 0.081475 kIOPS | +48.31% |

写 phase 中位数变化为 +3.06%、-2.69%、+3.21%、+2.70%，没有交换明显写性能。I10 首个样本在
read op 增加 98 -> 130 的同时，state barrier 仍从 547 降至 441；按事件数恰好省掉 130 次。

这个结果说明当前 random 4K 的首要瓶颈还不是“64 次 CXL cache-line transaction”，而是每个 read
人为附带的 durable control update。只有删掉该软件放大后，才有资格比较 DAX 与 block/device-cache。

I11 再以一个 64 B coherent publication descriptor 把 stable generation 的 mapping 留在 client。首个
always-admit candidate 使 one-shot sequential range 回退 4.68%，因此最终实现采用 two-hit admission：
第一次走原 exact-map 路径，第二次才保留 mapping，之后只做本地 descriptor load。最终消融使用同一
v5 release binary，off/on 均协商 publication capability，只切换 client cache，各七次中位数为：

| phase/工作量 | off | on | 变化 |
|---|---:|---:|---:|
| acquire RPC / intercepted read | 1.000000 | 0.004836 | -99.5164% |
| IOR hard read score | 0.003645 | 0.008637 | +136.95% |
| rnd4K easy read score | 0.000362 | 0.028567 | +7791.44% |
| MDTest hard read score | 0.081376 | 0.082066 | +0.85% |
| IOR easy read score | 0.094918 | 0.096915 | +2.10% |
| IOR hard read `t_delta` | 0.1467 s | 0.0610 s | -58.42% |
| IOR easy read `t_delta` | 0.1257 s | 0.1231 s | -2.07% |

所有 phase score 的负变化中位数均不超过 3%。random 4K 的 phase wall time由 1 秒 stonewall 主导，
cache-on 在同一窗口完成约 62 倍的 intercepted read ops 后再收尾，所以必须用操作率而不是总阶段时长
解释该 phase。这说明 random 4K 和 interleaved hard read 在当前模型上主要受 per-read RPC/mapping
支配；two-hit admission 则避免为 one-shot sequential range 保留 mapping。完整设计、MAD、wall time、
失败修正和样本路径见
[`iterations/I11-coherent-publication-read-cache.md`](iterations/I11-coherent-publication-read-cache.md)。

该结果仍不能回答真实 CXL-NAND 的 64 B demand load 与 4 KiB device fill 谁更快。它只说明在比较
DAX/block hybrid 前，软件端不应继续人为附加一次远程 lease protocol。

I12 把 runner 从 13 个常用 phase 扩展为 ISC26 extended 的全部 22 个输出 phase，加入 random 4 KiB
write/read、random 1 MiB write/read、MDWorkbench create/bench/delete、find easy/hard 和缺失的 MDTest
阶段。pfind 实际调用的是 Fortify `__realpath_chk`，不是可由 syscall hook 自动接管的单一 syscall；补齐
LegoFS 语义解析后，三类 find 的两个 rank 均能遍历。runner 同时硬性验证 15 类实际 syscall、6 次
`realpath` 和零 LegoFS-owned host forward。

扩展 workload 发现每个 lifecycle diagnostic event 都在 `fsync`，186 个 write 因而产生 2,361 次
非权威同步。正常性能模式删除这些 barrier、destructive failpoint 模式保留后，三个 candidate 的短时
`SCORE/SCOREX` 中位数相对一个完整 baseline 分别提高 155.3%/167.8%；MDWorkbench create/bench
分别提高 61.6%/76.3%，IOR hard write 提高 101.4%。payload checksum 仍为 0，state-log/data/WAL
durability 不变。完整 22-phase 表、调用计数和 find 零命中限制见
[`iterations/I12-io500-extended-coverage-and-trace.md`](iterations/I12-io500-extended-coverage-and-trace.md)。

本轮 find 只证明接口与遍历覆盖：一秒配置没有生成匹配 `*01*` 的文件，三个 find 均为零命中。正式
性能比较必须使用至少 30 秒配置并确保 predicate 命中；不能用当前 find score 选 directory layout。

I13 根据实际 I/O size census 把不超过 4 KiB 的 range 改成一次 server-owned Blob RPC，并只复用从未
映射的 small generation；随后删除 lifecycle close 中不推进 durability 的只读确认 RPC。2C1S quick
五次 direct 基线中位数为 0.136179，最终三次中位数为 0.151114（+11.0%）；1C1S 与旧样本基本持平。
匹配命中的 15 秒完整 profile 从 0.212745 提高到 0.219995（+3.4%），find 命中 10/2/2，payload
checksum 为 0，全部门禁通过。

该实验也量化了剩余结构问题：完整运行结束时仍有 1,026 个 Free small generation 和 907 个 mapped
retired generation，共使用 1,933/2,048 physical descriptors。small deletion leak 已关闭，但并发
live-object 仍是一对象一 descriptor；提高 descriptor 上限不构成设计修复。详见
[`iterations/I13-small-range-rpc-reuse-close.md`](iterations/I13-small-range-rpc-reuse-close.md)。

I14 用后续完整路径测量推翻了“小块 TCP 是最终解”的假设，并把生产 payload 统一为 DAX。per-server
owner arena 允许 unpublished candidate 在 fd 内原地累积，close/fsync 才 grouped commit；正常 trace
不逐事件同步，state delta 由线性 merge 生成。最终 topology 的 Blob/staging/legacy 和 payload checksum
均为 0。

几个关键反例直接约束了设计：47,008 B physical extent 使 hard-write 从 0.046763 降到 0.005836
GiB/s；whole-file flush 增加无效 persist bytes；512/1024 read-cache entries 会随 working-set 大小发生
同步 eviction storm。最终选择 32 write slots 和 2048 read entries。32/2048 的三次 2C1S bounded
SCORE 为 0.425602、0.376276、0.372976，中位 0.376276；相同 code 的 64/2048 两次中位为 0.338762。
这支持容量选择，但相对 I93 单次 0.388028 的全局提升仍不满足稳健声明。

更可靠的工作量收益是：同为 2,008 commit items，state persist 从 I93 的 1.475 s 降到 I110 的
0.822 s；512-entry 与 2048-entry 的 rnd4K read 为 0.002994 与 0.024703 GiB/s，release RPC 为
1686 与 144。完整结果、原地更新准入、回收和 multi-server 边界见
[`iterations/I14-unified-dax-arena-reclaim-multiserver.md`](iterations/I14-unified-dax-arena-reclaim-multiserver.md)。

I20 在 10-client shared-file IOR-hard 上把 medium class 收敛为通用 16 KiB，并用 exact-delta merge
避免大 range 的 full-COW 放大；相对 I19，write/read 中位时间下降 18.57%/21.75%。I21 随后用一个
有界 immutable file snapshot 取代 per-POSIX-read grant：layout metadata 一次返回，payload range 仍只
按需 DAX mmap。read acquire RPC 从 160 降为 10，等待从 14.720 s 降为 0.439 s，619 个实际 mapping
及 10,141,696 B trusted-direct read 保持不变。相对 I20，write/read 中位时间再下降 5.78%/30.35%。
snapshot release 携带 server 验证过的实际 mapped-range subset，因此没有把 4,600 个 metadata entry
误计为 I/O。详见
[`iterations/I20-medium-range-exact-delta.md`](iterations/I20-medium-range-exact-delta.md) 和
[`iterations/I21-file-read-snapshot.md`](iterations/I21-file-read-snapshot.md)。

I25--I28 在 10-client/2-server 的真实 `ior-rnd4K-easy-read` 上继续向下定位。只撤销从未映射 slots 的
shutdown revoke，使 GETM 从 10,568,248 降到 1,720,888、整轮 wall time 从约 427 s 降到约 123 s，
但 read score 保持在 `.015531/.015756` GiB/s，说明这是 cleanup 修复，不是数据路径加速。QEMU 同 line
特判和 TCP `NODELAY` 均无稳定收益；4-worker 的 4 KiB sequential prefetch 反而把 GETS/read 从约
12.9 放大到约 54.9，score 从 `.015756` 降到 `.000969`（-93.85%），已完全撤销。

该反例把后续方向收敛为：不能继续在每 64 B TCP coherence request 上模拟 page I/O；应让各 QEMU
映射同一 device-DRAM/DAX backing，以一次 page/range residency/authorization 替代 64 次 GETS，稳定
授权期直接 load/store，BI 只服务 handoff/revoke/reuse，durability 在 dirty-range flush 边界完成。
完整数据见 [`iterations/I25-I28-rnd4k-line-path.md`](iterations/I25-I28-rnd4k-line-path.md)。

## 6. 后续优化顺序

每轮保持一个主变量；顺序由当前 IO500 数值和协议终态共同决定。

1. **range-aware multi-server placement。** namespace 保留 home shard，file data 按 logical range
   映射 server；fsync 并行提交参与者后在 home shard 汇总，IOR-hard shared file 必须实际使用两 server。
2. **backing segment suballocation。** I20 已用通用 16 KiB medium range 和 exact-delta merge 消除主要
   full-materialize 放大；下一步让长期 owner-private segment 承载多个 range，继续删除 arena refill 和
   固定 slot 尾部浪费，不能按 IOR record 定制。
3. **host epoch/hardware revoke。** I21 关闭受控 POSIX bounded-file 的 per-read lease，但 `MAP_SHARED`、
   owner death 和超过 4,096 ranges 的布局仍需可证明的 revoke/quiescence，不能用 timeout 清 reuse guard。
4. **operation delta + V/D group commit。** I14 已做到一 group 一 state delta；下一步让
   `fsync/close/sync` 捕获 target 并推进 durable prefix，不能直接关闭 durability barrier。
5. **packed DAX small-object segment。** 一个 physical descriptor 管理多个 immutable small objects，
   并保持 create/unlink/recovery 的单 commit point；不再引入 Blob data class。
6. **size high-watermark 与 allocation domains。** 每 client/shard 批量分配，close/fsync reduction；
   去掉每次 write 的 size RPC 和 global allocator line。
7. **directory hash shard。** 先建立 create/unlink/rename transaction commit，再优化 MDTest hard 和
   find；不得用 benchmark filename 或 predicate 特判。
8. **共享 device-DRAM/DAX backing 与 page/range grant。** 先消除 QEMU 每 8 B MMIO callback 和每
   64 B TCP GETS/GETM；授权安装、BI revoke/TLB ordering、dirty-range persist 必须属于同一通用状态机。
9. **校准 SSD model 后优化 device-side policy。** host payload 保持 DAX；只有 device hit/miss、backing
   bytes 和 outstanding depth 可解释时，才决定 4 KiB fill、readahead、coalescing 和 queue depth。

优先级不采用“最容易改”的标准。每一步都必须减少最终热路径状态或工作量，同时保持 immutable
COW、BI ordering、durable boundary、generation 和 extent lifetime 的明确责任。

## 7. 评测边界

- IO500 workload/规则：[IO500 About](https://io500.org/about)、[Submission Rules](https://io500.org/rules/submission)。
- 普通 fsdax `read/write` 仍经过 copy；真正用户态直接 load/store 需要 mmap，见
  [Linux iomap operations](https://cdn.kernel.org/doc/html/latest/filesystems/iomap/operations.html)。
- 当前 1 秒 workload 的 `INVALID` 是预期且保留的诊断，不是 IO500 score。
- file-backed pool 不证明 CXL hardware latency、PLP 或 NAND 掉电持久性。
