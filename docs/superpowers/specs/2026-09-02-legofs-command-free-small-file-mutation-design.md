# LegoFS Command-free Small-file Mutation Design

状态：已确认，按 2026-09-02 r2 反证修订后实施；文档不提交

日期：2026-09-02

范围：LegoFS；不修改 QEMU、CXLMemSim、Linux、固件或 CXL 硬件协议

## 1. 决策依据

`directro-v12-vbd-cq-sampled-export-v2-2c1s-metadata-diagnostic-20260902-r16`
首次给出了有效的同请求时间闭环。该次固定工作量 `2C1S metadata-smoke` 中：

- `mdtest-hard-write = 0.003244 kIOPS / 21.892483 s`；
- 2 个 rank 共提交 152 条 CXL serving command；
- 其中 64 条 `OPEN_OR_CREATE_LIFECYCLE_PATH` 和 64 条
  `LIFECYCLE_COMMIT_DIRECT_WRITE_ARENA_BATCH_AND_CLOSE`，占全部 command 的 84.21%；
- client remote-wait 的关联样本中，authority request 占 66.15%，SQ/CQ handoff residual 占
  33.85%；
- authority request 内部 `dispatcher_route` 占 67.80%，admission 占 23.11%，编解码、调度、
  completion admission 和 CQE publication 合计不足 6%；
- 持久化等待只占 aggregate rank wall 的 0.67%，且 V=D=136、foreground D wait=0。

因此 CQ wait 是外层症状，不是单一可优化组件。只替换 sleep/yield 或调整 poll 次数即使达到理想上限，
也保留每文件两次 authority 执行，无法形成数量级提升。下一阶段必须删除 locality fast path 上的
per-file synchronous command，而不是继续微调 SQ/CQ。

`directmut-v13-command-edge-2c1s-metadata-pilot-20260902-r2` 又否定了两个不完整切片：

- 同一 parent 只允许一个 lane 获得整组 shard roots，使 2 个 rank 中只有一个 rank 命中；另一个
  rank 每次先 durable reserve 64 个 inode、随后才发现 parent 冲突。与 r16 相比，该 rank 的
  dispatcher backend 增加约 24.35 s。
- direct create 在下一条普通 command 的 dispatcher edge 同步 materialize；命中 rank 的
  dispatcher backend 增加约 24.24 s。两项合计约 48.59 s，占 r2 全部 backend 时间约 87.6%。

所以 durable allocation 必须位于无副作用的 lease claim 之后；而 direct-create 不能再作为可进入
IO500 的半成品。第一次性能候选必须同时闭合 create、packed write 和 last-close，普通 syscall 中不得
出现 command-edge materialization。

## 2. 选择与否决

采用 **authority-issued directory-local mutation lease + lane-owned CXL intent log + client direct
runtime publication + authority background durability drain**。

以下方案被否决：

1. 继续调 `10 us` CQ sleep、spin count 或 cooperative yield。r16 已把可归因 handoff 上限限制在
   33.85%，而之前 cooperative-yield pilot 已回退 11.1%。
2. close 后仅异步发送现有 commit command。若 close 返回时新版本尚未 V-visible，会破坏另一个
   process 随后 open/stat 的语义。
3. 根据 IO500 文件名、3901 B、phase 或 rank 预测未来 pathname 并预创建。这不是产品语义。
4. 让多个 host 对同一个 root 依赖未证明的跨 initiator CAS。fast path 只写 authority 明确授予的
   单写 shard/log；平台不需要额外私有原子或 fencing callback。
5. 修改 QEMU/CXLMemSim 的轮询、BI、PUTS/PUTM、fence 或超时行为。平台 artifact 在本阶段冻结。

## 3. 目标与非目标

### 3.1 目标

- 对满足 locality lease 的普通 regular-file `open(O_CREAT) -> write/pwrite(1..=4096) -> close`
  删除每文件的 `OPEN_OR_CREATE` 和 `COMMIT_AND_CLOSE` command。
- syscall 返回前完成 runtime visibility V；metadata/lifecycle/allocator 的 dependency-closed D 由
  authority worker 批量推进。
- `fsync`、`fdatasync`、`O_SYNC/O_DSYNC`、clean restart 和显式 sync 仍等待目标 version 的 D。
- 普通 lookup/stat/open/read 通过 CXL roots、markers、metadata/layout records 和 payload direct-read，
  不因 direct mutation 重新引入 RPC。
- 所有 steady-state serving 数据和控制记录都位于 CXL region；本机 DRAM 只保存 cache、队列镜像、
  fd/OFD 和计算 scratch。

### 3.2 非目标

- rename、hardlink、跨 authority transaction、MPI transport、mmap 和 physical takeover adapter 不在
  首个性能切片中重写。
- directory lease 冲突、跨 authority inode home、symlink、directory fd、复杂 ACL/lock、容量耗尽均
  fail closed 到现有 CXL SQ/CQ command；不得回退 TCP。
- 不在本阶段实现 segment compaction/reuse；既有 no-reuse/grace guard 保留。

## 4. 核心身份与布局

`DentryKey` 始终使用完整 parent identity：

```text
DentryKey {
    parent: FileId { home_authority, home_generation, local_ino },
    name_digest,
    name_len,
    name[NAME_MAX]
}
```

metadata segment 新增三个互不重叠、包含在 layout digest 中的 runtime 区域：

```text
DirectoryRootCatalog   // parent FileId -> directory incarnation + shard-root vector
DirectMutationArena    // lane-owned fixed records, markers, dentry/inode/layout after-images
DirectDurableCursor    // authority-owned per-lane continuous D cursor and failure state
```

每个目录仍使用固定数量的 virtual name shards。locality fast path 可以把一个当前无竞争的目录的完整
shard vector 授给一个 lane；这只是可撤销的优化条件，不把“create/unlink 单 participant”提升成全局
不变量。rename/hardlink 后 inode home 可与当前 name shard 分离，`FileId` 不改变。

`DirectMutationLease` 绑定 authority、format/layout generation、当前 Gate universe、lane/session
generation、完整 parent `FileId`、directory incarnation、租约 generation、精确 arena ranges、预授予
inode-ID block 和有效 virtual-shard mask。它是 runtime authority，不是 durable identity。

`TxnRef` 不携带必须跨 restart 保持相等的 ServingIncarnation；它自身包含
`authority_id + format_generation + segment_generation + marker_offset + txid + digest`，因此 reader
能在 CXL metadata 中直接确定性定位 marker。每次解引用必须处于并重新验证当前 ServingGate。

## 5. 单写与 publication 协议

每条 lane 只有该 client 写 intent record、per-shard admission word 和 visible producer cursor；authority
只写 membership、durable/retired cursor。intent lane 始终保持 SPSC，不要求跨 host CAS。共享 parent
允许多个 lane 各自维护单写 overlay root vector；同名互斥使用每 shard 的 Lamport bakery admission：
每个 participant 只写自己的 choosing/ticket word，并只读其他 participant 的 word。它只依赖平台已
证明的 coherent shared-memory aligned load/store 与 ordering，不引入 CXLMemSim 私有 atomic opcode。
短时间无竞争获取可本地 spin；观察到远端 ticket 持有后必须使用自适应本地
`spin -> yield -> sleep` 退避，避免 loser 用连续 CXL loads 挤压 winner。退避只改变重读频率，
不清 ticket、不改变 `(ticket,lane_id)` 顺序，也不把 elapsed time 当作 revoke、fencing 或安全证明。
实现必须记录 contended acquisition 的 observation 数和实际 wait time，IO500 门禁将其与阶段耗时关联。

authority-owned directory membership sequence 包围 lane 加入/退出。加入时先把 sequence 置 odd、等待
已发布 tickets 清零、发布新 catalog member，再置为新的 even；reader/writer 都执行“membership snapshot
→ roots/markers → membership revalidate”。participant 失联后 ticket 只能在 clean revoke/grace 或
`PhysicalIsolationCertificate` 证明安全后清除；timeout 只能 fail closed。

以下是由 record 和三个 cursor 联合解释出的逻辑状态，而不是让 client 与 authority 依次改写同一个
state cacheline：

```text
FREE
  -> WRITING        // client-owned record，尚未越过 visible cursor
  -> SEALED         // client-owned body、after-images、digest 完整
  -> VISIBLE        // marker/root 已发布且 client-owned visible cursor 已越过
  -> DURABLE        // authority-owned durable cursor 已越过
  -> RETIRED        // authority-owned retired cursor 已越过，且 grace 已完成
```

record header 只存 client-owned `WRITING/SEALED` publication 字段；`VISIBLE/DURABLE/RETIRED` 从
immutable record、root 与三个单调 cursor 派生。authority 不改写 client record，client 也不写 D/R
cursor。slot 只有在观察到 retired cursor 后，才能用新的 absolute sequence 覆盖；不存在双方写同一
cacheline 的“方便状态位”。

writer seal、runtime visibility 和 durability 是三个正交轴。`SEALED + VISIBLE + VOLATILE` 合法；
timeout 永远不能把它变成 DURABLE、RETIRED 或可复用。

client direct publication 顺序：

1. 进入 lane mutation admission，随后 acquire-load 当前 ServingGate；
2. acquire 当前 name shard 的单写 bakery ticket，记录并验证完整 directory membership；同时查询
   authority base root 与所有 active lane overlay roots，统一判定 existing/not-found；
3. 从 lease 的单写 ranges 分配 TxId、marker、dentry/inode/layout/FileVersion after-image；
4. 写 immutable payload/records，完成 provider profile 所要求的 coherence seal；V 路径不得无条件
   执行 persistence drain；
5. 写 `TxnMarker(COMMITTED_VISIBLE, digest)`；
6. 将本 lane 目标 overlay shard root 的 sequence 置 odd，安装新 root/TxnRef，再 release-store even
   sequence；
7. release-store lane visible cursor，增加 V；
8. acquire-load marker、root、membership 和 Gate 联合重验证，随后释放 ticket，syscall 才成功返回。

`FileVersionRecord` 至少包含：

```text
FileVersionRecord { FileId, version, size, blocks, mtime, ctime, layout_root }
```

目录 stat/readdir 读取 shard-root vector 时，与普通 direct-read 使用同一协议：在第一条 MetaRef load 前
进入 authority-local QSBR，记录 roots/markers，读取并 sum/max，随后联合重验证；continuation cookie
使用 directory incarnation + logical entry/chunk sequence，不能使用 raw segment offset。

## 6. syscall 垂直切片

### 6.1 Lease claim 与 Direct create

第一次 miss 或租约失效走现有 CXL command。authority 可以在该次 response 中返回当前 parent 的
`DirectMutationLease` 和资源 block。后续 eligible create：

lease grant 必须分成严格的前后两段：先只读解析 parent 并在 coordinator 中原子 claim
`(parent, lane)`；只有 claim 成功者才允许 durable reserve inode/arena block。冲突、重复、失效或被取消
的 claim 不得写 WAL、推进 allocator 或产生 persistence barrier。一个 parent 可包含多个 active SPSC
lane，但同一个 lane 只能有一个 active/pending lease。

```text
openat(O_CREAT)
  -> direct parent/root validation
  -> consume pre-granted FileId/OFD token/metadata slots
  -> publish empty inode + dentry + transaction marker
  -> install process-local OFD
  -> return fd without SQE
```

authority command dispatcher 在处理任何可能与 direct mutation 冲突的 fallback operation 前，必须先
关闭该 directory membership admission、等待 shard tickets 清零，再处理相关 lane prefix；不得在每条
无关 command 的入口无条件 drain。另一个 client 的 direct reader 读取 base + active overlays 的联合
runtime roots，不等待 legacy materialization。

### 6.2 Direct small write and close

复用已实现的 packed 4 KiB cells 和 process-wide segment mapping cache：

```text
write/pwrite
  -> take a pre-granted private cell
  -> memcpy + dirty spans + coherence seal
  -> create immutable layout entry and FileVersionRecord
  -> publish inode/layout marker and shard root

close(last OFD alias)
  -> revoke local RW protection
  -> publish writer-token release in the same lane record
  -> return after V; no SQE
```

不同文件的数据 prepare/persist 不得被 whole-file lock 串行；同一文件冲突解决和最终 FileVersion
publication 仍有序。dup/fork 共享 OFD，child 首个 LegoFS syscall 仍采用 lazy rebind，不在复杂
atfork handler 做 remote registration。

## 7. Durability、恢复与回收

authority worker 按 lane visible cursor 扫描 SEALED/VISIBLE records，验证 Gate/lease generation、TxId、
record checksum、marker digest、root reachability 和 payload coherence receipt，然后把同一 authority 的
metadata WAL、lifecycle state、allocator 与 payload dependency 合成 batch。每个 authority 只推进自己的
连续 durable prefix；跨 authority transaction 只有 dependency-closed 的完整 commit 才能接受。

`RootAnchor`、directory roots、TxnMarker 和 visible cursor 都是 runtime state，不是 recovery authority。
restart 读取 durable records，在第一个 invalid/hole 停止，重建 metadata/lifecycle 和 runtime roots，令
`V=D`，完成 per-authority grace 后才 `SERVING(new incarnation)`。

lease 撤销先关闭新 publication，捕获 membership/grace，等待已有 writer/reader 退出，再令旧 roots
不可达。segment 只有在新 reader 无法从任何 published/prepared root 获得后才进入 `RETIRED`。失联
client 一直 quarantine until proven safe；timeout、mapping loss、普通 STOPPED 都不是 safety proof。

## 8. Provider 与硬件边界

本设计只要求平台正式提供的 coherent shared-memory load/store 和对应 mapping attributes。V-before-D
继续使用三档 provider profile：

- `COHERENT_SEAL_NO_WRITEBACK`；
- `COHERENT_SEAL_NEEDS_WRITEBACK`；
- `D_BEFORE_V`。

release/acquire 只是 ordering/coherence contract 的组成部分，不单独作为 persistence、host death 或
physical isolation proof。functional QEMU+BI model 的结果必须继续标记
`physical_hardware_evidence=false`；不把 vendor callback 或 CXLMemSim 私有超时行为写进协议。

## 9. 可证伪门禁

每个切片都先跑静态检查、模型/单测；只有形成 syscall 语义闭环的候选才运行一组固定工作量
`2C1S metadata-smoke`：

1. ABI、claim、多-lane membership、duplicate-create 和 crash/recovery 子切片只运行聚焦测试，不启动
   QEMU；claim 冲突必须证明 allocator/WAL/persistence work=0。
2. 第一次 QEMU 候选必须同时使 eligible `OPEN_OR_CREATE` 与 `COMMIT_AND_CLOSE` command 降到不超过
   实际 lease/refill misses，2 个 rank 都获得 shared-parent membership，direct-created files=64，且
   hard-write 出现明确 >20% 正信号；否则停止。
3. 每次均要求 SQE=CQE、零 post-ready TCP/tarpc/Blob/staging/fallback、零 foreground checkpoint wait、
   unchanged QEMU/CXLMemSim/kernel/firmware hashes。
4. 只有单组正信号才补一组 confirmation；只有 confirmation 同号才跑一次 2C1S tiny 全 13 phases。
5. 2C1S correctness 和性能均通过后才依次 4C1S、6C1S，最后 10C1S official IO500。所有结果统一
   报告 GiB/s、kIOPS 和 elapsed。

正式 A/B 才使用既有规则：`rMAD=1.4826*MAD/median`，primary improvement
`>max(5%,2*rMAD)`，protected median regression `<=3%`。明显负信号不靠增加样本掩盖。
