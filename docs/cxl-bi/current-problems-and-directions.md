# CXL Back-Invalidation 基线问题与修改方向

状态：滚动问题基线（含 I01-I28 结果）
日期：2026-08-15

## 1. 文档目的

本文只记录当前实现已经确认的问题、证据、不能破坏的正确性条件，以及候选修改方向。它不规定每轮实验怎么执行；可重复的优化循环见
[`optimization-loop.md`](optimization-loop.md)。

从本地 3FS/IO500 接口、现有 POSIX 路径和两套状态机逐操作推导出的详细设计见
[`interface-derived-design-analysis.md`](interface-derived-design-analysis.md)。本文的问题编号以该文的
接口级分析作为解释依据。

IO500 专用建议与现有 COW 的逐项核对、实际两 rank 基线及 I10--I12 前后比较见
[`io500-design-assessment.md`](io500-design-assessment.md)。

后续优化必须引用本文中的问题编号。新的证据可以补充或关闭问题，但不得在没有新实验结果的情况下把基线事实改写成推测。

## 2. 冻结基线

### 2.1 源码身份

| 组件 | 基线版本 |
|---|---|
| LegoFS 父仓库 | `1721b34` |
| 原始证明 BI superrepo（P0） | `bfc9d15ee48413d521b37232dbeab74118331b9a` |
| CXLMemSim | `c8d346944600dc139fe89fabfb956569776ef4cd` |
| QEMU | `893057423bedc2220c285d0637bd30eab34f0e8f` |
| BI 内置 LegoFS | `a2edd5105cb7d3ad8e92a2724bba03bcbeedb71b` |
| Linux | `ed6701fb6d49bd5ba2384968d1f545f1fd03e5c2` |
| U-Boot | `d5948c7033dc8b2352099b4fd906cb8cc9cc0bdd` |

父仓库通过 `platform/CXLMemSim-riscv` 保存 BI platform。原始 P0 曾用内置 LegoFS `a2edd51` 生成冻结证据；当前集成已经删除该嵌套 gitlink，BI 只构建本仓库父目录这一份 LegoFS。QEMU、Linux、U-Boot 和 CXLMemSim 仍由 platform 管理。

### 2.2 已通过的 1 client + 1 server 证据

权威结果位于 6787p：

```text
${WORKSPACE_ROOT}/CXLMemSim-riscv-legofs/out/legofs-type3/runs/
  20260814T043507.034157Z-1345446/result.json
```

该结果已经证明：

- 两个 `qemu-system-riscv64 -M sifive_u` 实例并发生存；
- 两个 Type-3 endpoint 以不同 host ID 加入同一 MESI-v2 domain；
- U-Boot 配置 HDM decoder，Linux 暴露 `/dev/dax0.0`；
- LegoFS strict lifecycle-direct write/read 完成，Blob、staging 和 legacy payload 均为零；
- 1,024 条 node1 dirty `SNP_DATA_INV` 与同一操作、映射范围、64B MODEL ACK 和 dirty completion 精确关联；
- 严格顺序为 `unmap < snoop < ACK < dirty completion < store success`；
- timeout、protocol error、delivery failure、server-copy failure 和残留进程均为零。

这证明了功能模型中的 dirty ownership handoff 和 LegoFS seal 路径。它不证明真实 CPU cache、物理 CXL link、介质掉电持久性或物理硬件性能。

### 2.3 基线性能与放大

同一运行的 `node1.log` 报告：

```text
write_secs=53.935083  read_secs=25.880775
write_mib_s=0.001    read_mib_s=0.002
```

这些时间只用于同一 QEMU/TCG 模型、同一 host 配置下的相对比较。更稳定的结构性事实是：

| 指标 | 基线值 |
|---|---:|
| 应用写入 | 65,536 B |
| 应用读取 | 65,536 B |
| direct write 计数 | 65,536 B / 1 op |
| direct read 计数 | 1,048,576 B / 1 op |
| direct read 放大 | 16x |
| DAX mapping | 2 MiB |
| `SNP_DATA_INV` delta | 2,048 |
| 精确关联的 node1 dirty invalidation | 1,024 |
| MODEL ACK delta | 49,152 |
| data completion delta | 33,792 |

`result.json` 中的 2,048 是 benchmark 全部 `SNP_DATA_INV`；1,024 是满足 node1 dirty seal 关联条件的子集，两者不能混用。

### 2.4 本地 2C1S bring-up 证据

三 endpoint runner 已经能启动一个 server guest 和两个 client guest，三个 endpoint 使用唯一
coherence host ID，并且只构建父仓库这一份 LegoFS。bring-up 依次暴露了三个问题：

1. 首次运行中，字符型 devdax 的 fabric region ID 错误地包含 guest-local devtmpfs inode，导致 node2
   与 node0/node1 派生不同身份并在 `connect_fabric` 时 fail closed。现已改为：普通文件保留
   `(st_dev, st_ino)` 身份，字符/块设备使用设备号、容量和类型；真实硬件仍应由硬件 region identity
   或 attestation 替换该模型规则。
2. 第二次运行用 LegoFS 小文件作 client barrier。一个 1 B marker 仍触发 1 MiB lifecycle COW、2 MiB
   DAX mapping 和完整 payload checksum；运行在进入 same-range case 后已产生 411,206,737 B coherence
   trace，并最终遇到 host fence。测试协调现已移到宿主 TCP barrier，测试控制流不再进入 LegoFS
   namespace/data/coherence/persistence 统计。
3. 去掉 marker 污染后的运行在第一个真实 workload 即发现 P19：两个互不重叠的 32 KiB write 被
   canonicalize 到同一 1 MiB range，输家连续提交 64 个冲突 operation 后向应用返回 `EAGAIN`。

第三次失败结果为：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T181831.554882Z-575295/result.json
```

该结果的 `cleanup.owned_processes_remaining=0`；barrier 仅完成 `disjoint-created`，并准确记录另一个
client 停在 `disjoint-written`。它是有效的失败基线，不是 2C1S correctness pass。

I01 修复 blocking write 准入后，完整 2C1S 已通过：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T192943.928743Z-651594/result.json
```

五类 case 共 9 个有结果的 client-case 全部完成精确 byte-pattern 校验；client-crash 得到
`owner_teardowns=1`，最终 pending/active/quarantine、BI error 和 owned process residue 均为 0。I01 的
完整前后对比见 [`iterations/I01-range-write-admission.md`](iterations/I01-range-write-admission.md)。

## 3. 必须保持的正确性边界

硬件 BI 只能代替 cache-line 可见性协议，不能代替以下语义：

1. 同一逻辑 range 的并发写必须有唯一顺序或明确冲突结果。
2. 读者只能看到完整的一个 published generation，不能读到新旧版本拼接。
3. durable success 之前，数据和恢复所需的 commit record 必须都进入声明的 persistence domain。
4. lost reply 重试必须幂等，终态不能从 success 变成失败或反向变化。
5. 旧 extent 在仍可能被读者使用时不能复用；BI 不等于 logical lifetime revoke。
6. client crash、server crash 和重连不能让 stale owner 获得写权限。
7. namespace 的 rename、truncate、unlink 与数据 generation 必须保持可恢复的顺序。
8. 不允许因为 fast path 失败而静默进入未经统计的 Blob、staging 或 host-filesystem 路径。

任何优化如果删除了软件状态，都必须说明上述哪一个机制接管了对应责任。

## 4. 当前问题目录

### P01：证明策略与生产 coherence 策略混在一起

BI runner 对 server endpoint 设置了 `coherence-v2-read-exclusive=on`。因此 server 的普通读也会请求 exclusive ownership。它确保 seal 一定产生 `SNP_DATA_INV`，适合证明，但会破坏读共享并制造 ownership ping-pong。

修改方向：

- 保留 read-exclusive 作为命名明确的 proof/negative-control 模式；
- 生产读使用普通 GETS；
- 只有 writer handoff、reclaim 或显式 range revoke 使用 exclusive/fence；
- 分别统计 proof-forced invalidation 和 production-required invalidation。

### P02：单个 block 写包含过多串行控制往返

当前 POSIX lifecycle 写在热路径上至少包含：

```text
range_generation
reserve -> prepare -> direct_grant -> store_direct
              -> persist -> commit -> publish
```

这是至少八次串行控制 RPC，尚未计算 metadata lookup、文件长度更新和 op-id grant。并发度再高，也无法隐藏同一个 I/O 内部的依赖链。

修改方向：

- 第一步把不需要独立故障边界的阶段合并成一个 `prepare_write` 和一个 `publish_write`；
- 随后改为 SQ/CQ command，由 shard owner 一次校验 generation、完成 persist/replication 并发布；
- 重试状态保留在慢路径，不为每个正常 I/O 增加往返。

I04 证明“只合并 RPC、仍逐 transition durable”没有收益，已拒绝。I05/I06 随后把 durable state 改为
append-only frame，并将 production direct write 收敛为 grant 前和 publish 前两个 durable barrier；
1C write 较 I03 减少 8.30%，2C 五场景合计减少 5.82%。因此阶段式 fsync 子问题已关闭；两个 RPC
仍是过渡形态，最终预算仍是 batched SQ/CQ，而不是继续堆叠 fused RPC variant。详见
[`iterations/I04-fused-direct-rpc.md`](iterations/I04-fused-direct-rpc.md) 与
[`iterations/I06-two-barrier-direct-write.md`](iterations/I06-two-barrier-direct-write.md)。

I13 曾让小 range 使用一次 Blob RPC。I14 的完整 workload 与路径计数表明，保留两套 payload protocol
会重复 coherence/persistency 状态，也让 TCP RTT 决定小块上限，因此已由统一 DAX owner arena 取代。
同一 fd 在 unpublished candidate 上累积 dirty span，close/fsync/window-full 时按 server 一次 grouped
commit；最终 topology gate 的 Blob/staging/legacy payload 均为 0。P02 剩余问题集中在 grouped commit
的 payload/state persist、metadata size 和跨 server range placement，而不是再融合一种 RPC。

### P03：全局 lifecycle mutex 串行化不相关 range

`LifecycleStore` 的 durable state 由单个 mutex 保护。prepare copy、checksum、persist 和状态更新均可能在该临界区内执行。不相关文件或 range 也会互相阻塞，2 client 场景无法线性扩展。

修改方向：

- 先将耗时数据操作移出全局锁，以 generation 重新校验闭合竞态；
- 再按 `(file_id, chunk_id)` 或固定 shard 拆分 owner、lock 和提交队列；
- 全局结构只承担 namespace epoch、恢复 checkpoint 等低频工作。

### P04：固定 1 MiB COW 对小写造成数据放大

64 KiB partial write 使用 1 MiB canonical range。prepare 会复制或清零完整 1 MiB；客户端为 full checksum 读取完整 1 MiB；server 又在 seal、commit 和 publish 重读 candidate。一次成功 direct write 因而至少扫描四遍完整 range。

修改方向：

- 64 KiB page-COW 或 delta log 服务小随机写；
- 1–4 MiB immutable extent 服务 aligned/append/checkpoint 写；
- chunk/page 粒度必须是 workload policy，不能由一个常量覆盖所有路径；
- production coherence path 默认不做 payload checksum；若另行启用端到端 integrity profile，只允许在数据写入、persist 或 replication 的已有遍历中融合一次。

I07 已删除 fresh allocation 上的 1 MiB 热路径清零：新 layout v4 只从 clean-free pool 分配，release
在入 free list 前 sanitize。64 KiB write 的 GETM 从 18,560 降到 2,176，write 从 3.424492 s 降到
0.753438 s；I08 后最终为 0.702302 s。该结果关闭“fresh extent 重复清零”，但没有关闭 overwrite 时
复制完整 1 MiB base、1 MiB ownership false conflict 或 2 MiB mapping 放大。完整边界见
[`iterations/I07-clean-free-extents.md`](iterations/I07-clean-free-extents.md)。

I13 曾把第一次 I/O 的通用 size class 固定为 4 KiB、512 KiB 或 1 MiB。I20 根据 10-client 实测把
medium class 收敛为 16 KiB，并修正 group commit：primary candidate 保留自己的 dirty bytes，只从旧
immutable extent 复制全部 dirty spans 的补集，后续 writer 也只复制 exact dirty spans。相对 I19，
IOR-hard write/read 中位时间分别下降 18.57%/21.75%，commit items 和 read mappings 从 1,995 降到 619。
这关闭了当前 medium full-materialize 放大，但 range 仍同时承担 conflict、publication 和 physical slot
职责，后续应以 segment suballocation 继续拆开。

I14 实测否决了“47,008 B operation-sized physical extent”：IOR-hard write 从 0.046763 降到
0.005836 GiB/s。page-align 后再合并 persist 虽恢复到 0.035663 GiB/s，mapping/acquire 数仍过高。
该反例说明不能把 physical allocation 直接做成 operation-sized。I20 采用 16 KiB power-of-two range、
owner-private arena 和 exact-delta merge 后避免了该退化；下一步是让较大 private segment suballocate
多个 range，而不是恢复 512 KiB whole-range materialization。

### P05：read 已复用 mapping，write 仍按 I/O mmap/munmap

I11 已让 published direct-read mapping 在 fd/open lifetime 内复用：稳态 cache hit 只读一个 64 B
publication descriptor 和请求数据，不再执行 mmap/munmap。I14 又让 write 使用 per-server、per-size-class
owner-private arena；同一 fd/window 的后续写原地更新 unpublished candidate，提交边界才释放或复用 slot。
因此 P05 的 per-I/O write mapping 已关闭，剩余问题是 arena refill、跨 range batching 和硬件权限隔离。

修改方向：

- trusted/HPC 模式采用长期映射：published arena 只读、每 client private arena 可写；
- extent 权限按批次授权，不按 I/O 授权；
- 不可信 client 必须由 device aperture、IOMMU/PASID 或等价硬件机制隔离，不能把 BI 当权限系统；
- 保留 exact-map 模式作为安全慢路径和对照组。

### P06：read fast path 已本地化，physical reuse 仍缺 revoke/host epoch

I03 前 direct read 需要 acquire、validate、release 三次 RPC，并读取完整 canonical range。它保证 extent
不被提前复用，但代价与每个读操作绑定。

I03 已删除其中的数据放大：production read 只 load/copy 请求 slice，64 KiB 请求的实际 direct-read
bytes 从 1 MiB 降到 64 KiB，`GETS` 与 `SNP_DATA_DOWNGRADE` 从 16,384 降到 1,024。lease 和 mapping
identity 仍覆盖完整 immutable generation，未放松 lifetime/reclaim。

修改方向：

- POSIX read 使用本地 RCU/QSBR read epoch，完成 copy 后进入 quiescent state；
- 批量读在一个 epoch 内完成；
- 如果 native API 把裸 CXL 指针交给应用，必须保留显式 release，但 release 更新本地/共享 epoch，不同步 RPC；
- reclaim 必须等待全部 live host 越过 retire epoch，并在复用前完成 range revoke/fence。

I08 进一步证明 acquire 已是 immediate-read 的 linearization point：它返回 immutable generation，并在
grant 前持久化 reuse guard；紧邻的 validate 不能封住随后 server restart 的竞态，故从 production
短读删除。五次 1C read 中位数从 I07 的 0.492466 s 降到 0.437026 s，两个 2C read case 合计减少
7.40%，正确性 gate 全部通过。validation API 仍供长期 cached mapping 和诊断使用。

因此 P06 当前开放的是 acquire/release 两次 RPC、per-I/O mapping 和远程 lease registry，不再包含
full-generation data read 或 immediate validate。下一步必须用 host-local epoch/descriptor cache 一次性
消除整套 per-read 远程协议，而不是逐个删除必要检查。详见
[`iterations/I08-acquire-is-read-linearization.md`](iterations/I08-acquire-is-read-linearization.md)。

I10 又删除了 `direct_mapped=true` 已经 durable 后每次 direct-read 重写同一状态的 barrier；第一次
`false -> true` 仍严格 persist-before-map。真实 IO500 四个读 phase 的三次中位数提高 45.78%--49.75%，
但 acquire/release RPC 和 mmap/munmap 仍在，因此 P06 保持开放。详见
[`iterations/I10-monotonic-direct-map-persist.md`](iterations/I10-monotonic-direct-map-persist.md)。

I11 引入每 backend slot 一个 64 B coherent publication descriptor、有界 two-hit admission 和 client
mapping cache。同机七组 IO500 消融中，acquire RPC/read 从 1.0 降至 0.004836，命中率 99.5164%；
IOR hard read 和 rnd4K score 分别提高 136.95% 和 7791.44%，IOR easy read score 提高 2.10%，所有 phase
score 的负变化中位数不超过 3%。replace/truncate/unlink 在 durable transition 后失效 descriptor，server
restart 通过新 epoch + 全表 reset 使旧 mapping fail closed。结果是 1 秒 file-backed INVALID 诊断，不能
外推为硬件性能。详见
[`iterations/I11-coherent-publication-read-cache.md`](iterations/I11-coherent-publication-read-cache.md)。

因此 P06 已关闭“稳定 generation 的 per-read RPC/mmap”，仍开放两项 lifetime 终态：cache miss/close
仍登记 server lease；曾 direct-map 的 retired extent 因缺少 BI/hardware revoke 与 live-host epoch 而
永久禁止复用。下一步不能用 timeout 清 guard，必须证明 `invalidate -> ACK/completion -> host epoch`
后才能回收 physical slot。

I14 以 active read registry、completed release tombstone 和 unsafe-generation guard 补齐普通 cached
read 的 lifetime：最后一个 trusted unmap 完成后，retired generation 可回收；不完整 release、连接丢失
或 restart 无法证明时继续 fail closed。I90 的 1,980 个 mapped-retired generation 在 I93 变为
`direct_mapped=0`、`reusable=2042`。这关闭了受控 POSIX read-cache 的正常回收；application MAP_SHARED、
进程无法执行 release 的硬件 revoke/host epoch 仍属于 P15/P06 的开放边界。

I19 把逐 range grant 合为每 POSIX read 一次，I20 又把 47,008 B I/O 的 canonical layout 从 1,995 降到
619 ranges；但 160 次 TCP acquire 仍累计等待中位数 14.720 s。I21 改为 bounded immutable file
snapshot：每 process/file 一次 server lease，layout metadata 一次返回，619 个 payload ranges 仍按需
DAX mmap。10-client acquire RPC 从 160 降为 10，等待降到 0.439 s，IOR-hard read 中位时间从 3.483
降到 2.426 s；write 同时从 9.960 降到 9.384 s。release 精确报告并由 server 验证实际 mapped subset，
因此 619 个 client mapping 与 619 个 trusted-direct read 一一对应，4,600 个未必访问的 metadata entry
不被误计。

因此 P06 已关闭 bounded、受控 POSIX reader 的 per-read/per-range remote lease，保留的开放边界是：
超过 4,096 ranges 时仍走 batched fallback；application `MAP_SHARED`、进程失联和 server restart 后的
强制回收仍缺少 hardware revoke/live-host epoch。不能用 timeout 或无证据 ACK 清除这些 reuse guard。
详见 [`iterations/I21-file-read-snapshot.md`](iterations/I21-file-read-snapshot.md)。

### P07：状态持久化和证据 trace 都在热路径同步 fsync

每次 lifecycle 状态变化都会序列化整个 durable state，写临时文件、fsync、rename、fsync parent directory。每条 lifecycle trace 也会 flush + fsync。这使证明设施本身成为主要瓶颈。

本地七 case multiclient generator 的 16 次 direct store 和 7 次 read 实际产生 122 次 state-file
`rename`、162 条 lifecycle trace 和 406 次 `fsync`；406 正好等于 `122 * 2 + 162`。这不是次要噪声，
而是当前 host 路径的主同步工作量。

修改方向：

- durable state 改为 append-only commit log + 周期 checkpoint；
- 多个独立操作 group commit；
- trace 写入预分配 ring，由后台异步落盘；correctness 模式可同步，performance 模式必须记录是否关闭或降采样；
- trace 丢失不得伪造 success，严格模式在 ring overflow 时 fail closed。

I05 已把 full-state atomic replacement 改成 append-only framed log；I06 将正常 direct write 收敛为
两个 durable barrier，旧逐阶段接口只服务 failpoint/crash oracle。1C 每次完整运行记录 13 个 state
frame、8 个总 barrier，五类 2C gate 通过。尚未关闭的是同步 evidence trace、普通 write 被赋予 durable
success，以及跨 operation group commit。详见
[`iterations/I05-append-only-lifecycle-log.md`](iterations/I05-append-only-lifecycle-log.md) 和
[`iterations/I06-two-barrier-direct-write.md`](iterations/I06-two-barrier-direct-write.md)。

I10 进一步证明了“状态 log 已经 append-only”并不等于“每次 append 都必要”：一个 IO500 样本完成
130 次 direct read，并精确少了反事实旧路径会增加的 130 次 state barrier。剩余工作仍是把易失 lease
与 durable lifetime guard 分开，并完成 group commit，而不是放松 crash/reuse 不变量。

I12 将 recovery authority 与 diagnostic trace 明确分开。正常性能运行仍逐条写出并 flush JSONL，但不再
对每个 trace event 执行 `fsync`；destructive process-exit failpoint 模式保持逐事件 durable。一个完整
extended baseline 的 186 个 lifecycle write 对应 2,361 次非权威 trace barrier，删除后三个 candidate
样本仍完整记录 3,113--3,215 个事件且 trace barrier 为 0。权威 state-log/data/WAL barrier 没有改变。
22-phase 短时 `SCORE/SCOREX` 中位数分别提高 155.3%/167.8%，但 before 只有一个完整样本，不能替代
30 秒交错 A/B。详见
[`iterations/I12-io500-extended-coverage-and-trace.md`](iterations/I12-io500-extended-coverage-and-trace.md)。

I14 将正常 trace 改为有界内存缓冲，在 audit/退出时批量落盘；destructive failpoint 仍同步。一次
grouped write 只持久化一份 lifecycle delta frame。`changed_map` 改为有序 iterator 的线性 merge后，
同为 2,008 items 的 state persist 从 I93 的 1.475 s 降到 I110 的 0.822 s（-44.3%）。P07 剩余的是
payload persistence domain 与未来 V/D group commit，不再是逐事件 trace 或全状态序列化。

### P08：普通 write 被赋予同步 durability

当前 direct write 在返回前执行 `lifecycle_persist`。这比普通 POSIX write 所需语义更强，也让每个小写承受 persistence barrier。

lifecycle fd 的 `fsync/fdatasync` 在更新 visible size 后只查询 `lifecycle_file_info`，没有推进新的
durable boundary。I09 已让 IO500 MDTest `-Y` 的 `sync()` 和 LegoFS fd 的 `syncfs()` 命中 LegoFS；在
当前 durable-write profile 中，data/commit 已逐 write durable，namespace WAL 也在 mutation 返回前
durable，因此这里只执行全 server authoritative audit 并要求 pending operation 为零。它修复了逃逸，
但还不是未来 V/D 模型中的 captured-target/group-commit。

修改方向：

- 明确定义 visible epoch 与 durable epoch；
- 普通 write 在 coherent visibility 达成后返回；
- `fsync`、`fdatasync`、`O_SYNC/O_DSYNC` 等待 durable epoch；
- checkpoint workload 可以批量写 extent，最后用一个 manifest commit 建立原子可见点；
- 如果选择 durable-write profile，必须单独命名并测量，不能与普通 write 混合。

### P09：状态和 fallback 面过宽

当前同时保留 Blob、staging、legacy、lifecycle Blob、direct write、direct read 及 capability negotiation。兼容性有价值，但让生产 direct path 的状态组合和错误处理过多。

修改方向：

- `direct-v2` 使用独立、fail-closed 的协议版本和构建/运行 profile；
- fallback 只存在于兼容 profile，不能在性能实验中动态选择；
- 每个 result 必须记录 profile，并要求非目标路径所有计数为零；
- 旧 lifecycle 保留为 correctness oracle 和回归对照，不在原地一次性重写。

I14 已将 strict production payload 统一为 DAX；1C1S/2C1S/2C2S 的 Blob、staging、legacy payload
计数均为 0。相关兼容 RPC 暂保留为显式 profile/negative control，但不再按大小动态选路。

### P10：2C1S/2C2S 功能基线已通过，扩展性证据仍需补齐

历史 E2E 只有 node0 server 加 node1 benchmark client。当前本地 runner 已扩展为三个独立
QEMU/CXL endpoint，并实现 disjoint-write、same-range、writer-reader-handoff、shared-read 和
client-crash 五类 workload、唯一 host ID、精确 byte-pattern、negative control、宿主带外 barrier、
fail-fast 和 owned-process cleanup。

I01 后完整 runner 已通过。当前证据证明：同一 range 两个 writer 形成完整 publication order；
writer-reader handoff 和 shared-read 返回精确数据；一个 client 非正常退出后另一个 client 可以覆盖写、
同步并读回，且 owner cleanup 后系统静止。

尚未证明的性能性质是：两个不同 canonical range 是否真正并行、shared read 在稳态是否避免
invalidation storm、client 数扩展后 per-range queue 和全局 lifecycle worker 的尾延迟如何变化。因此
P10 的功能 bring-up 已关闭，扩展性部分转入 P03、P11 和 P19 后续迭代。runner 继续作为每轮 mandatory
gate，不能删除 case 或放宽 fail-closed 检查。

I14 的最终 2C2S extended run 证明两个 server 都有非零 DAX write/read、namespace group 和 durable
commit，并且各自使用独立 pool/arena/cache，终态无 pending、quarantine 或 mapping。它也暴露了
pathname-only placement：server 0/1 的 read ops 为 291/1869，单个 hot file 没有 range striping；
2C2S SCORE 未稳定超过 2C1S 中位。因此当前是“多 server 功能支持”，不是“多 server 性能扩展”。

现有 `legofs-lifecycle-multiclient` 在一个 current-thread Tokio 进程中建立两个 RPC session/owner，
属于很有价值的 host-local semantic gate；它不是两个进程、两个 QEMU host ID 或 2C1S 性能证据。

### P11：现有 performance telemetry 不足以定位下一轮问题

当前 `control_ops` 主要是 fabric 统计，并不能代表 lifecycle RPC 数；`result.json` 没有保存日志中的 write/read seconds；lifecycle 的 `monotonic_ns` 实际是事件序号。`direct_mapped_extents=1` 在映射已经 unmap 后仍存在，名称也容易被误解为 live mapping。

修改方向：

- `result.json` 直接记录 phase latency、p50/p95/p99、CPU time 和 wall time；
- 分开统计 RPC、SQE/CQE、mmap、checksum bytes、persist bytes/barriers、lock wait、snoop opcode；
- 区分 `active_mapping`、`ever_direct_mapped`、`reuse_blocked` 和 `active_grant`；
- 所有跨进程顺序使用 host capture clock 或经过校准的公共时钟，事件序号只用于单流顺序。

I11 已补齐 direct-read 的 cache hit/miss/invalidation、descriptor load、data mmap、acquire/release RPC
计数，并让 IO500 runner 同时验证 cached 与 uncached control 的配平关系。这关闭了 read-cache 的
RPC/mapping 归因缺口；逐 phase latency 分布、CPU time、lock wait、write mapping/persist 和 BI snoop
仍未进入统一 `result.json`，P11 因而保持开放。

I12 又把 IO500 实际执行的 syscall 按名称聚合进 `result.json`，并增加 trace event/barrier/durable
计数及 audit/JSONL 行数一致性检查。当前 22-phase 运行可以精确回答“哪些调用被 handle/reject/forward”
和“证明 trace 花了多少同步 barrier”；仍缺逐操作 latency、CPU、lock wait、state serialization bytes/op
与 BI snoop 的统一关联，因此 P11 继续开放。

I13 又加入实际 read/write size bucket、最大 I/O、Blob/direct bytes/ops，并通过 small-path和 close 的
分步样本证明 TCP RTT 会限制 2C1S。当前最关键的缺口已经具体化为：没有按 RPC 名称统计
authorization、metadata size、open/lookup、handoff/revoke 次数，也没有 RPC latency/queue wait。
下一轮在改变 owner protocol 前必须先补这组计数。

I14 已加入 grouped write 的 prepare、payload persist、state build/persist、publish、trace 和 total
纳秒计数，以及 per-server placement/counter 聚合。I90 表明 payload/state persist 分别占 grouped
commit 的 69.9%/23.9%，使下一主问题从“TCP 可能慢”收敛为可测的 persistence/state cost。仍缺 BI
snoop 与 device-side NAND/DRAM latency 的逐 phase 关联。

### P12：persistency 证据仍是功能模型边界

Linux patch 让 CXL devdax `fsync` 调用 `dax_flush`，CXLMemSim 使用 file-backed `ssd-stream`。这能验证软件调用链和故障处理，但不能证明真实介质的 power-fail atomicity 或 ADR/eADR 边界。

本轮本地 E2E 还得到 QEMU 的明确警告：宿主 backing file 不是 DAX，`pmem=on` 无法保证宿主
crash 后的 persistence。因此本轮 `passed` 只证明 guest/Linux/LegoFS/CXLMemSim 的功能与事件
顺序，不能把其中的 `persisted` 字段解释成真实 power-loss durability。

修改方向：

- 所有结果明确标记 `functional_model_only`、`visibility_domain` 和 `persistence_domain`；
- 在模型中加入精确 crash cut 和 torn-write/flush-failure negative control；
- 在真实硬件可用前，只比较软件路径工作量与相对性能，不声称介质持久性结论。

### P13：真实 IO500 syscall census 已闭合，需随接口扩展持续门禁

“syscall 进入 intercept”与“syscall 最终由 LegoFS 执行”是两件事。intercept 的 dispatcher 仍可能
返回 `ForwardToKernel`；若调用涉及 LegoFS base path/fd，这会让 IO500 在 host filesystem 上完成而
结果仍显示成功。application-created thread 也可能进入 hook、但没有 thread-local LegoFS client。

本轮已经实现第一层处置闭包：每个进入 LegoFS client dispatcher 的调用只能归入 handled、rejected、
non-LegoFS forward 或 forbidden LegoFS forward；最后一种在真正返回内核前被转换为 `ENOTSUP`。
无 fd/path 的全局 `sync()` 也被视为 LegoFS durability boundary。I09 首轮真实 IO500 确实捕获到两个
rank 的 `sync(2)` forbidden forward；补齐 `sync/syncfs` 后，accepted 复测中 forbidden LegoFS forward
为零。summary v2 记录 PID/TID/MPI rank 和逐 syscall disposition。

这一步的目的不是再拦截一次 syscall，而是证明 intercept 之后没有逃逸。现有 IO500 ISC26 v2 的
22 个 extended 输出 phase census 已完成；以后升级 IO500、启用新 phase/API 或改变 thread model 时
必须重跑。pfind 还暴露了 syscall census 本身看不到的 library ABI：Fortify 构建直接调用
`__realpath_chk`。I12 为 LegoFS namespace 实现 `realpath/__realpath_chk`，并要求三类 find 的两个 rank
合计至少 6 次。rename、truncate、link、symlink、chmod/chown 与 application `mmap` 不是这组 IO500
phase 的实际调用，继续由定向接口测试覆盖，不能伪称 IO500 已测。V/D captured-target 语义仍归
P08/P17，而不是把 P13 重新打开。

修改方向：

- 按 syscall 类型统计 handled、rejected、non-LegoFS forward 和 forbidden LegoFS forward；
- 已判定属于 LegoFS path/fd 的 unsupported operation 返回 `ENOTSUP`，不得 forward；
- 逐 rank/thread 证明 interception coverage；
- 任一 forbidden forward 使 performance run 无效。

### P14：namespace、layout 与 lifetime 缺少单一事务点

metadata WAL、内存 namespace、lifecycle file record 和跨 server layout update 不是一个原子 publication。
`read_metadata` 不持有 `namespace_layout` mutex，因此 mutation 过程中可能先观察到名字。rename 跨
distributor host 返回 `EXDEV`；同 host rename 也会在成功后串行更新其他 server。unlink 则先删除
metadata，再清理数据；完整 open-but-unlinked lifetime 仍未实现。

修改方向：

- directory name-hash shard 使用 immutable delta/root；
- create/unlink/rename 的所有 participant 引用同一个 transaction descriptor；
- 单个 visible commit word 是 runtime linearization point，单个 durable commit 是 recovery point；
- open fd 按 inode identity 继续访问，last close/mapping epoch 后才 retire extent；
- 跨 shard rename 不再由 distributor hash 人为返回 `EXDEV`。

### P15：应用 `mmap/msync` 与跨 host PTE lifecycle 尚不存在

当前 direct mapping 是 LegoFS client 内部的 per-I/O mmap，不是 application MAP_SHARED。CXL BI 可以
使同一 DPA 的 cache line coherent，却不能让一个 host 的 truncate 自动更新另一个 host 的 PTE。

修改方向：

- 初始 POSIX/IO500 profile 对 LegoFS fd 的 application mmap/msync 明确 fail closed；
- 将 MAP_SHARED 作为独立 kernel/FUSE-DAX/DAX fault-path 里程碑；
- mapped extent 保持 CXL-visible DPA 稳定，write fault 获取 range ownership；
- truncate/unlink 在跨 host PTE revoke 与 mapping epoch结束前不得复用物理 range。

### P16：payload checksum 被错误地当成 coherence 协议

当前 64-bit FNV-1a 在 client、seal、commit、publish 对每个 1 MiB direct-write range 扫描四遍。本机
release 等价 loop 测得每遍约 2.359 ms，四遍约 9.44 ms。对 MDTest hard 的 3901 B write，checksum
bytes/useful bytes 约 1075x；4 KiB random write 为 1024x。

它只能发现“某两次读取之间 bytes 改了”，不能证明 owner、BI completion、publish ordering、extent
lifetime 或 durability，并且最后一次 hash 后仍有 TOCTOU。

当前证明 profile 还把 server 的 checksum read 配成 read-exclusive，用它偶然制造 GETM 和 BI。
这说明删除 checksum 时必须用显式 owner handoff/BI fence 取代这个触发手段；它不是保留 payload
hash 的理由。新门禁应直接观察 revoke、ACK、dirty completion 和 publication，而不是借一次全量
数据扫描间接触发 coherence。

修改方向：

- production lifecycle payload checksum bytes 目标为 0；
- coherence 由精确 grant、owner/generation、BI fence、immutable publication 和 epoch reuse 直接证明；
- IO500 `-R/-X` 继续作为独立 application oracle；
- WAL frame CRC 和可选介质 integrity profile 单独统计，不重新塞进每个 lifecycle transition。

I02 已关闭 production lifecycle-direct payload checksum 子问题：write/read 均使用无-checksum 标记，
seal 只对 dirty interval 的 cache line 做显式 BI ownership acquire；commit/publish 不再读 payload。
1C1S write 中位数从 13.230473 s 降到 3.848400 s，checksum counter 为 0，1,024 条 dirty line 和严格
顺序仍通过。Blob transport 与可选非零 integrity tag 保留为独立 profile。完整结果见
[`iterations/I02-direct-coherent-acquire.md`](iterations/I02-direct-coherent-acquire.md)。

I13 的 production small Blob 也曾使用无-checksum 标记。I14 已进一步删除按大小选择的 Blob data
class；所有 topology gate 的 DAX payload 非零而 Blob/staging/legacy 为 0，payload checksum 仍为 0。
可选 integrity profile 可以保留非零 tag，但不得回到 production payload 热路径。

### P17：IO500 durability boundary 已可进入，V/D 区分仍未完成

IOR write 使用 `-e` 在阶段末 `fsync`；MDTest create 使用 `-Y` 在计时内调用 `sync`。I09 已消除
`sync` host forward，并在当前 durable-write profile 下验证这些 boundary 全部进入 LegoFS。普通 lifecycle
write 仍逐操作 persist，`fsync/sync` 主要是 query/audit，因此 benchmark 仍无法区分 visible write
throughput、group commit 能力与真正 captured-target durability latency。

修改方向：

- 每 file/shard 分离 visible sequence `V` 与 durable prefix `D`；
- 普通 write 更新 V，`fsync/fdatasync/sync/syncfs` 捕获 target 并推进 D；
- `O_SYNC/O_DSYNC` 使用 durable-success profile；
- crash recovery 回到 durable commit 覆盖的完整状态，不能恢复部分 namespace/data transaction。

### P18：`ssd-stream` 尚不足以裁决 device-side fill/coalescing policy

当前 runner 的 `ssd-stream` 使用 4 KiB page、16 MiB cache、16-page readahead、
`io_uring=false`、`O_DIRECT=false`，并禁用 active latency injection。它能建模 residency、fault、
eviction 和 dirty flush，但没有校准 device-DRAM hit 与 NAND miss 的两级延迟。

现有 `bytes_written` 还同时累计 logical write bytes 与 dirty page backing writeback，无法直接解释
write amplification。

修改方向：

- 拆分 logical/backing read/write、demand/readahead hit/miss、dirty flush、fsync latency；
- 在 residency、miss latency、outstanding depth 和 4 KiB/47,008 B/1–2 MiB workload 上做 sweep；
- host payload 已由 I14 固定为单一 DAX path；上述 sweep 用于选择 device-side 4 KiB fill、readahead、
  DRAM residency 和 NAND coalescing，不再用于重新引入 TCP/Blob data path。

### P19：相邻非重叠 write 被 1 MiB ownership 放大并以忙重试失败

2C1S smoke 让 C0 写 `[0, 32768)`、C1 写 `[32768, 65536)`。应用 byte ranges 不重叠，但
`canonical_lifecycle_range` 把两者都变成 `0:1048576`。一个 client 获得 candidate 后，另一个 client
在赢家仍进行 2 MiB mapping 和 full-range checksum 时执行了固定 64 次：

```text
range_generation -> new operation_id -> reserve -> range_conflict -> yield_now
```

64 次 `yield_now` 没有形成等待或公平性；每次冲突还创建 operation 终态、持久化 lifecycle state 并
写 trace。最后 `write()` 返回 `EAGAIN`。这同时违反 blocking POSIX write 的可用性、disjoint-write
correctness gate 和性能目标，也放大 P04、P07、P16。

不接受的修补包括：把 64 改成更大的常数、加入固定 sleep、让 benchmark 把两个 offset 人为分到
不同 1 MiB block、或在应用层吞掉 `EAGAIN`。正确方向是：

- 以实际 semantic write interval 或 page/delta 为冲突 key，大 backing extent 只作为布局/合并单位；
- 每个 range shard 使用一个 owner queue，对真正重叠的 operation 排序，对不重叠 delta 并行或合并；
- blocking write 提交一次稳定 op-id 后等待 completion/notification，不反复创建 durable rejected op；
- 同一 immutable next-generation 中合并不重叠 delta，或让不同 page generation 独立发布；
- 只在显式 nonblocking API 才向应用返回 `EAGAIN`；
- 记录 queue wait、false-conflict bytes、merge width、retry RPC 和 cross-range snoop。

下一轮应先建立该 queue/interval 语义和对应 host-level history，再回到三个 guest 验证：相邻
non-overlap write 必须完成且数据精确，同 range 仍只有一个 publication order，无关 range 不产生
cross-range data snoop。

I01 已完成其中的可靠 completion 子问题：普通 write 使用一个稳定 op-id，服务端按 exact
`(file_id, LogicalRange)` FIFO 等待，客户端不再预读 generation 或忙重试。首个 2C1S case 的 operation
从 65 降为 2，`range_conflict` 从 64 降为 0，五类 2C1S case 全部通过。

P19 仍未完全关闭：I20 将 medium write 拆到 16 KiB canonical ranges，并允许同 range 的并发 candidate
按 exact dirty spans 合并为一个 generation，因此不再整段覆盖或复制 512 KiB base；但同一 16 KiB
range 仍由一个 queue 排序。下一步只有在 overlap/queue-wait 数据证明该队列成为瓶颈时，才把 admission
key 继续细化到 interval/page delta；不能为了理论并行度提前引入第二套复杂协议。

### P20：small-object 已统一 DAX，但 physical descriptor 仍按对象分配

I13 只允许 never-mapped 4 KiB generation 回收；I14 的 trusted-unmap path 已让普通 DAX small object
在最后 reader 退出后回收，最终 run 的 `direct_mapped=0`。这关闭了正常 lifecycle 的单调泄漏，但
Free 表示逻辑可复用，不表示多个并发小对象能共享一个 physical descriptor。

不接受的修补是提高 `max_extents`、缩小 descriptor 字段、或提前复用 mapped generation。正确方向是：

- physical descriptor 管理较大的 device segment，而不是一个 4 KiB POSIX object；
- segment 内 append immutable `{object id, generation, attrs, payload}` record，并由 compact object index
  定位；
- create/write/close 只需一次 record persist + index publication，unlink 写 tombstone；
- GC 只迁移没有 active mapping 的 segment，或通过明确 revoke/epoch 后迁移；
- recovery 从 committed records/index root 重建，不让 per-object free list 成为新的全局热点。

该问题先由 MDTest easy/hard 的 descriptor/object、bytes/object、segment fill ratio 和 recovery time
度量，再实现 DAX segment packing；不能只优化 3,901 B 常数，也不能退回 Blob。

### P21：multi-server lifecycle placement 仍以 pathname 为单位

当前 client 用 pathname distributor 选择 lifecycle owner；一个 inode 的全部 ranges 留在同一 server。
I14 的 2C2S 中两个 server 均工作，但 read ops 倾斜为 291/1869，且增加 server 没有形成稳定总分提升。

正确方向是：

- namespace inode 仍有单一 home shard，避免两个 metadata authority；
- file data 以 `(file_id, logical range shard)` 映射到 server，并让 layout descriptor记录目标 region；
- open cache 一次取得 range map，稳态 read/write 不因每个 I/O 再查 pathname owner；
- fsync/close 对实际涉及的 servers 并行提交，最后以 inode/home-shard commit 汇总 durability；
- IOR-hard 单 shared file 必须同时在两 server 产生可解释的 data bytes/ops；同 logical range仍只有一个
  owner，不用跨 server replication 冒充 striping。

在 failure domain/replication 需求明确前，不引入 3FS 的 CRAQ 或 TCP payload replication。先解决单
coherent domain 内的 range placement、commit fan-in 和故障原子性。

I22 已在 10-client/2-server/12-QEMU BI 平台上建立同一 64 GiB region 的两个 32 GiB 非重叠 allocator
partition，并由 client handshake 验证边界。tiny 中两台 server 都有真实 direct bytes，证明功能路径
成立；但 matched IOR-hard 三轮中 server write ops/items 恒为 `0/10`、`0/619`，10c2s 写中位数仅比
10c1s 快 2.81%，读反而慢 3.30%。因此 P21 的证据已从推测变为精确 negative control，仍保持开放。
完整结果见 [`iterations/I22-shared-region-multiserver.md`](iterations/I22-shared-region-multiserver.md)。

I23 已关闭 P21 的核心 data-placement 子问题：namespace home 保持唯一，1 MiB backing stripes 在
server 间轮转，semantic range ownership 不变；同一 IOR-hard file 的 619 items 稳定拆为 274/345，
三轮写中位数下降 6.68%，Blob 为 0。完整结果见
[`iterations/I23-range-striped-multiserver.md`](iterations/I23-range-striped-multiserver.md)。topology migration、
striped truncate、crash 后 peer-orphan GC 和 cross-home rename 仍保持开放。

### P22：multi-server close 的 home high-watermark 仍串行持久化

I23 已并行完成各 data server 的 DAX persist/publish，但之后 10 个 client 各自调用一次 home inode
size update。首次 matched run 中这些 RPC 累计 6.176 s、平均 617.6 ms；它们在同一个 inode 上重复
写 metadata WAL/lifecycle state，成为新的 commit fan-in 热点。

正确方向是把已经 durable 的 per-client high-watermarks 在 home server 取 `max`，用一个 lifecycle
frame 持久化并作为 close/fsync visibility point，再把 metadata map 当作可恢复投影更新。不能省略
barrier、异步确认 close，或让最后到达者覆盖更大的 size。应验证 concurrent requests 共享一个 cut、
crash 后恢复最大值、metadata WAL 不重复写，并以 I23 三轮结果作同条件性能基线。

I24 实测否决了“额外等待 1 ms 后做 size-group”：barriers 只从 49 降到 47–48，write 中位数反而
回退 2.33%。请求到达错峰时，定时聚合不是正确热路径。源码已恢复 I23；完整 negative result 见
[`iterations/I24-rejected-size-group.md`](iterations/I24-rejected-size-group.md)。P22 继续开放，下一步应让
已有 home-shard commit 自然携带 EOF，或采用无等待的 durable max，而不是再增加一层排队协议。

### P23：guest CXL data window 仍退化为 8 B MMIO + 4 KiB TCP grant

LegoFS 已删除稳定读的 per-read RPC，production payload 也全部走 DAX；当前 QEMU 已把 coherence
grant 从旧的 64 B line 提升到 4 KiB shared range，但 CFMWS memory region 的
`max_access_size=8` 没有改变。一个 4 KiB POSIX read 仍产生约 512 次 MMIO callback，每次都进入
mapping/hash lookup、cache/state lock、DPA translation 和嵌套 AddressSpace access。guest 所谓 DAX
仍不是授权后的 host direct mapping。

I25--I28 的 10C2S `rnd4K` 实验确认：shutdown 中 never-mapped slot 的无效 revoke 已删除，GETM 从
10,568,248 降到 1,720,888；但同-line 特判和 TCP `NODELAY` 均没有稳定收益。64 B GETS 上的 4 KiB
prefetch 把 GETS/read 从约 12.9 放大到约 54.9，score 从 `.015756` 降到 `.000969`，已撤销。详见
[`iterations/I25-I28-rnd4k-line-path.md`](iterations/I25-I28-rnd4k-line-path.md)。

I36 在当前 4 KiB shared-range 实现上完成了 1C1S、2C1S、2C2S、10C1S、10C2S 各三轮固定
IOR-easy 实测。单 client 只有 8.882/10.137 MiB/s write/read；10C1S 聚合仅扩展到
6.487x/6.593x；第二台 LegoFS server 的变化不超过 1.33%。相同配置的 perf 采样中 client QEMU/TCG
占约 82% cycles，而 LegoFS server QEMU 与原生 CXLMemSim 约为 7.5%/5.1%。完整数据与门禁见
[`iterations/I36-ior-easy-topology-baseline.md`](iterations/I36-ior-easy-topology-baseline.md)。

正确方向不是新增 small-block TCP path，而是把 device DRAM 暴露成所有 endpoint 的共享 DAX backing：

- semantic owner 或尚未 publish 的 private/clean-free range 一次取得 write grant 后原地更新；
- immutable published range 一次取得 read grant 后直接 load；
- conflicting grant 先撤销 direct mapping/TLB，再完成 BI ACK/completion，最后交接 owner；
- CBO clean 只记录 dirty line/range，最终 flush、`fsync` 或 close durability boundary 才提交 persist range；
- server 从 shared device-DRAM range drain/coalesce 到 SSD backing，payload 不经 coherence TCP；
- grant、mapping epoch、generation 与 physical reuse 保持 fail closed，不能用“共享 mmap 可见”代替权限
  和生命周期证明。

第一实现阶段只建立 shared backing/residency/persist 的可测试基础；第二阶段才切 QEMU direct mapping，
并用同一 workload 做严格前后对比。基础阶段没有热路径变化时，不得声称 IO500 性能提升。

## 5. 从 3FS 借鉴什么、不要照搬什么

3FS 的关键启示不是某个 RPC 名字，而是让高吞吐数据路径从同步 POSIX 控制链中独立出来：异步 Iov/Ior 批处理、open 后缓存 layout、较大的 immutable chunk、按 owner/shard 排队，以及只在真正需要一致性的边界更新动态属性。对应到带 BI 的 CXL 数据库/文件系统：

- per-thread/per-NUMA SQ/CQ 承接批量命令，控制面不再为每个 I/O 串行往返；
- open/lookup 后缓存 immutable layout 和 published descriptor，正常读不远程续 lease；
- writer 写 private extent，数据 persist/replicate 后只原子发布小 descriptor；
- disjoint range 由不同 shard owner 并行，同 range 只在一个 owner 处排序；
- 大顺序写使用大 immutable extent，小随机写使用 page/delta，不能强迫两者采用同一 COW 粒度；
- replication/CRAQ 只在跨 failure domain 的需求出现时加入，不能拿它替代单 coherent domain 内的 generation、publish 和 reclaim 规则。

不应照搬 3FS 的网络数据搬运路径：本设计已有 CXL load/store 与硬件 BI，目标是让软件只处理逻辑版本、权限、持久化和故障恢复。也不能因为追求接口兼容，把异步 native path 包回多次同步 lifecycle RPC。

逐 syscall、IO500 phase 和 state machine 的完整映射见
[`interface-derived-design-analysis.md`](interface-derived-design-analysis.md)。

## 6. 推荐的渐进修改序列

这里是优先级，不是一次性实施清单。每一项仍须经过独立优化循环。

1. **I0：实验可信链。** intercept 后 syscall disposition/thread coverage、三 endpoint runner、统一 counter、逐 IO500 phase 运行。
2. **I1：semantic write scheduler。** I01 已完成稳定 op-id、exact-range queue/completion 和禁止 busy retry；后续继续完成 semantic interval/page delta 与 backing extent 分离。
3. **I2：visibility/durability。** 引入 V/D、真正实现 `fsync/fdatasync/sync/syncfs`，普通 write 不逐 op barrier。
4. **I3：namespace transaction 与 lifetime。** create/rename/unlink 单 commit point、跨 shard rename、open-unlink、truncate epoch。
5. **I4：proof/performance 分离。** production payload checksum 已由 I02 归零；继续完成 async trace、append/group-commit state log 和 read-exclusive 仅 proof。
6. **I5：一次 batched write command。** I14 已让所有 payload 走 DAX arena，并在同一 open/owner
   epoch 内累积 private delta、按 server grouped commit；下一步减少 commit 内的 persist/state cost。
7. **I6：semantic sharding、AG 与 small-object packing。** directory/range owner、per-shard queue/log、
   inode/extent/log 批量 allocation；多个 immutable small object 共享 physical segment descriptor。
8. **I7：immutable publish + epoch reclaim。** I14 已完成受控 POSIX read-cache 的 completed-unmap
   reclaim；application mmap/crash 情况仍需 host epoch 与 range revoke。
9. **I8：自适应 granularity 与单一 DAX data plane。** I14 否决 operation-sized physical extent和
   small TCP path；下一步只在 DAX 内分离 page/delta conflict unit 与 large backing extent。
10. **I9：native SQ/CQ API。** POSIX 保持兼容；性能路径采用 per-thread/per-NUMA Iov/Ior。
11. **I10：kernel-integrated MAP_SHARED。** stable DPA、write fault owner、PTE revoke、mapping epoch 和 `msync`。
12. **I11：shared device-DRAM direct mapping。** page/range grant 后直接 DAX load/store；TCP 只承载
    control，BI revoke 与 dirty-range persist 分别关闭 coherence 和 durability 边界。

顺序可以被新证据调整，但不得跳过 I0，也不得在 telemetry 不能解释结果时同时修改多个热路径机制。

## 7. 目标架构，而非下一次补丁

长期方向是：

```text
ordinary write:
  private extent -> BI seal -> atomic publication(V++)
                 -> asynchronous data/log commit(D advances)

durable write:
  private extent -> BI seal -> data/log durable commit
                 -> atomic publication(V=D)

read/reclaim:
  immutable read -> epoch retirement -> range revoke/fence
                 -> generation++ reuse
```

硬件 BI 应主要处理 descriptor、owner 和真正发生写者切换的数据 cache line。正常 immutable read 不应主动取得 exclusive ownership。软件仍负责版本、持久化、原子发布、故障恢复和逻辑 lifetime。

## 8. 暂不接受的“优化”

- 只关闭真正的 semantic/application oracle 或 timeout，使 benchmark 更快但降低 fail-closed 能力；删除重复 payload hash 只有在 owner、BI fence、publication、epoch 与外部数据 oracle 全部接管后才允许；
- 用 write-through 掩盖 dirty BI 或持久化顺序问题；
- 在一次迭代中同时改 QEMU coherence、LegoFS protocol、数据粒度和 persistence；
- 因为方案最短、最方便或改动最少，就选择偏离最终正确/高性能架构的热路径；
- 只报告最好的一次 QEMU 时间；
- baseline 与 candidate 使用不同 platform commit 却直接比较；
- 重新引入第二份 LegoFS checkout，导致实际修改和被测源码分叉；
- 以“硬件会处理”为理由删除 generation、writer ordering 或 reclaim barrier。
