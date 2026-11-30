# LegoFS Direct CXL Metadata Design

状态：7 组配对门禁已接受，正在固化产品默认并执行最终正确性门禁

日期：2026-09-01

## 1. 目标与证据

本切片删除 `stat(existing)` 的同步 SQ/CQ command，而不是继续调整 CQ
polling。基线是 `cqbreakdown-v9-2c1s-tiny-20260831-r1`：2,453 个
serving calls 累计等待 CQ 348.820212 秒，即 142.201 ms/call；CQ completion
publication gate 仅占 0.062%，所以继续微调 gate、spin 或 timer 不会触及主要
问题。相同运行中 foreground durability dependency wait 为 36.625133 秒，仍由
后续 V/D 切片处理，但它不能消除 read/stat 的逐 syscall round trip。

### 1.1 `CQ wait` 的嵌套边界与根因分类

客户端的 `cq_wait_ns` 不是一个可单独优化的硬件延迟，它是从 SQE 已经发布到客户
端观察并消费对应 CQE 的整段 wall-time envelope：

```text
t0 client publishes SQE
   [server request-discovery / progress latency: currently residual]
t1 authority starts the successful poll_request
t2 authority finishes poll_request             successful_request_poll
   [spawned task becomes runnable]
t3 dispatcher task starts                      authority_queue
t4 dispatcher returns                          dispatcher_backend
t5 completion publication admission acquired   completion_publication_wait
t6 CQE becomes visible                         cqe_publish
   [client completion-discovery latency: currently residual]
t7 client consumes CQE
```

因此，`CQ wait` 包含上述所有服务端子区间；`SQ publish` 则发生在该 envelope 之前。
五个服务端计时在单个请求内互不重叠，但它们与外层 `CQ wait` 嵌套，不能再与
`CQ wait` 相加。跨 rank 累加的秒数也不是 IO500 wall time 或 CPU utilization。
当前 46.010% residual 至少包括 `t0 -> t1`、`t6 -> t7`、guest vCPU 未获调度、
progress loop 没有运行以及尚未细分的序列化；它不是“硬件 cacheline 延迟”的同义词。

基线中的嵌套占比按 `cq_wait_ns=348.820212 s` 归一化如下；这些百分比只分解外层
CQ envelope，不表示 CPU utilization，也不能再彼此与 CQ wait 相加：

| CQ envelope 内部区间 | 累计时间 | 占 CQ wait |
|---|---:|---:|
| successful request poll | 104.150617 s | 29.86% |
| authority queue | 22.593174 s | 6.48% |
| dispatcher/backend | 45.494884 s | 13.04% |
| completion-publication admission | 0.215058 s | 0.06% |
| CQE publication | 15.875607 s | 4.55% |
| 尚未分类的两端 discovery/scheduling/progress residual | 160.490872 s | 46.01% |

这个分解给出明确的责任边界：publication gate 不是主瓶颈；硬件 cacheline 也没有被
证据指认为主瓶颈。可被 LegoFS 消除的是每个 metadata syscall 强制经历的完整 SQE、
authority progress、dispatch、CQE 往返。剩余 residual 若要继续优化，必须再记录
`SQE visible -> first authority observation` 与 `CQE visible -> client observation` 两个
边界，二者之外的时间才可分别归到 guest scheduling/progress；不得把 residual 整体
命名为硬件、TCG 或 CQ polling 开销。

TCG 是 QEMU 的 CPU 指令翻译/模拟器。它会放大 guest 指令、vCPU scheduling 以及每次
共享映射访问的成本，但它不要求文件系统为一个 `stat` 建立 SQE、唤醒 authority、
spawn future、dispatch、发布 CQE 再由客户端轮询。后者是 LegoFS 的同步 command
协议所选择的放大倍数。因此当前结论严格写成：

> 已证明主要等待发生在 LegoFS 逐 syscall 同步 command envelope；尚未证明物理 CXL
> cacheline 是主因。TCG 是平台放大器，逐请求往返是软件协议根因候选。

用四层同 payload 测量来证伪该判断：

1. direct mapped cacheline/load microbench，给出平台访问下界；
2. 最小 no-op SQ/CQ command，隔离 transport + progress + scheduler 往返；
3. 现有 `READ_METADATA`，在 no-op 上增加 dispatcher/metadata 语义；
4. 本设计的 Gate + Root + dentry chain + inode direct read。

若第 4 层删除 `READ_METADATA` opcode 和相应 CQ wait，并在相同 QEMU+BI 平台取得大于
20% 的 paired improvement，则根因属于软件协议放大；若第 4 层仍由 direct mapped
loads 主导，才把剩余瓶颈归到平台访问成本。无论哪种结果，本切片都不修改 QEMU、
CXLMemSim 或硬件语义。在完成这组证伪前，不再把 spin/yield/timer 或 CQ publication
gate 微调视为核心性能候选。

本切片的 primary 是固定工作量 2C1S metadata-smoke 的
`mdtest-hard-stat` kIOPS。接受条件是 paired median improvement
`> max(20%, 2*max(rMAD_baseline, rMAD_candidate))`，每一 arm 的
`rMAD = 1.4826 * MAD / median`；至少四个 paired ratios 为正，受保护 phase
median regression 不得超过 3%。未达到 20% 就删除候选行为，不用小收益掩盖
仍然错误的协议边界。

2026-09-01 的 7 组同 payload、同平台哈希配对结果已经证实该软件协议判断：候选把
82/82 个 `READ_METADATA` command 删除，`mdtest-hard-stat` 中位数从
0.014190 提升到 0.211014 kIOPS，即提升 1407.8%，7/7 paired ratios 为正；baseline
和 candidate arm 的 rMAD 分别为 2.04% 与 6.85%。受保护的 hard-write 与 hard-read
中位回退分别为 2.37% 与 1.97%，均在 3% 门槛内。证据范围仍是 QEMU+CXLMemSim BI
functional model，`physical_hardware_evidence=false`；该结果证明的是 LegoFS 软件
往返放大，而不是物理平台性能。

删除临时 A/B selector 后的最终产品产物也已通过。`directmeta-v10-product-2c1s-metadata-r1`
得到 hard-stat 0.222948 kIOPS，82/82 metadata commands elided；
`directmeta-v10-product-2c1s-tiny-r1` 完成全部 13 个 phase，473/473 commands elided，
`READ_METADATA=0`，1994 个 SQE/CQE 配平，verifier 返回预期的
`[OK] But this is an invalid run!`。两者的 serving-ready 后 TCP、tarpc、transport
fallback 和 unsupported call 均为 0；QEMU、CXLMemSim、Linux SHA-256 分别仍为
`c2077683...`、`a613c071...`、`1620c8b2...`。

## 2. 约束

- 不修改 QEMU、CXLMemSim、Linux、firmware、CXL wire protocol 或硬件语义。
- bootstrap 之后不允许 filesystem TCP、tarpc、Blob TCP 或 socket fallback。
- direct miss/stale/capacity exhaustion 只能回退到现有 CXL SQ/CQ opcode。
- 直接读取依赖正式的 coherent shared CXL mapping capability。当前 QEMU+BI
  结果仍标记 `FunctionalModelOnly`，不得冒充物理硬件证据。
- RootAnchor 和 publication cells 是 runtime visibility state，不是 recovery
  authority。恢复仍由 durable WAL/lifecycle/allocator records 决定，并在开放
  ServingGate 前重建 runtime publication。
- 第一个版本只为 single-authority、本地 inode 提供 direct hit。remote-home、
  PREPARED、cross-authority 和不能由有界 hash probe 证明的 lookup 都走现有 CXL
  command；不走 TCP。缺失 hint 本身不是 fallback 理由。
- metadata segment 固定有界；segment 满时 fail closed to CXL command，不回收、
  不猜测 reader 已退出，也不通过 timeout 复用空间。

## 3. 选择的最小架构

采用 capability-backed、确定性开放寻址的 runtime publication hash，而不是
client-only metadata cache，也不在第一版实现 CXL B-tree/LSM。authority 在共享
CXL metadata segment 中维护 runtime publication cells；reader 有 hint 时直接读
固定 offsets，没有 hint 时从完整 `DentryKey` digest 进行最多 64 次线性 probe。
客户端在本机 DRAM 中缓存的只是可选定位 hint，metadata 本身每次从 CXL
publication 读取并验证。

hint-only 原型已经被 changed-path 实测否定：82 次 metadata demand 中只有 7 次有
hint，75 次重新提交 `READ_METADATA`，candidate 的 hard-stat 反而退化 8.3%。因此
no-hint 不能再作为正常冷路径入口；共享 CXL hash lookup 是本切片的必要组成部分，
不是后续可选优化。

这个边界遵循 Unix 风格的三个独立部件：

1. `CxlDirectMetadataStore` 只负责发布 RootAnchor、dentry cells 和 inode/file
   version records；
2. `CxlDirectMetadataReader` 只负责 read admission、定位、读取和重验证；
3. `DirectMetadataHintCache` 只保存 path 到定位 hint 的 DRAM 映射；miss/stale 先走
   同一 reader 的 bounded cold lookup，只有不能形成完整证明时才走原 CXL command。

不增加新的 daemon、socket、线程或远程 allocator。direct reader 是同步内存读取，
publisher 复用已有 metadata mutation serialization。

## 4. CXL runtime layout

serving format generation 从 9 升至 10，layout digest 同步改变。每个 authority
partition 在 transaction journal 之后、lifecycle data pool 之前保留一个
256 MiB、按 protection granularity 对齐的 metadata segment：

```text
metadata_anchor_range       one protection-granularity unit
dentry_cell_range           approximately one half of remaining bytes
inode_record_range          remainder
```

segment 不在启动时清零；RootAnchor 的 segment generation 决定哪些 cell 可读，
避免 256 MiB 启动写放大。`dentry_high_water` 是当前 generation 的占用计数，不是
可读 offset 上界；hash table 的 geometry 由 `dentry_capacity` 固定。

### 4.1 RootAnchor

RootAnchor 使用独立 sequence cache line 加一条固定宽度 little-endian payload
cache line。payload 至少绑定：

```text
authority_id
format_generation
layout_digest
segment_generation
publication_sequence
grace_sequence
root_file_id
dentry_high_water
inode_capacity
state = BUILDING | READY | DISABLED
```

writer 将 sequence 从 even 改为 odd，发布一个完整 mutation batch，再发布新的
even sequence。reader 只接受前后相同的非零 even sequence 和 `READY` 状态。
sequence 与 generation 不允许回绕。

### 4.2 Dentry publication cell

每个 cell 为固定 128 bytes，绑定完整 `DentryKey(parent FileId, name bytes)` 的
SHA-256 digest、parent FileId、current child FileId、present/tombstone/fallback
state、cell generation 和 segment generation。首 slot 由 digest 的低 64 位对
capacity 取模决定，之后最多线性 probe 64 个 slot。server 的 cell map 以完整
DentryKey 为 key；一个 offset 在同一 segment generation 内永远不分配给另一个
DentryKey，tombstone 也继续占据原 slot。

reader 遇到同 generation 的其他 key 就继续 probe；遇到全零 cell 或旧 segment
generation 时，只有在 RootAnchor 和 ServingGate 最终重验证不变后才返回
NotFound。cell 损坏、64 次 probe 耗尽或 fallback cell 均返回 CXL command，不能把
不确定性误报为 ENOENT。

hint 保存 dentry cell offsets 的完整 component chain，而不只保存 leaf。reader
用当前 path component 与已读取的 parent FileId 重新计算完整 DentryKey digest，
并逐级验证 child 成为下一 component 的 parent。因此 directory rename/unlink
会使旧 path chain 失败，不能绕过祖先解析。

single-authority v1 只发布 committed dentry。PREPARED entry 不生成 direct hint；
未来接入 PREPARED 时必须携带可从已映射 segment/base mapping 确定定位的 TxnRef，
并把 marker 与 roots 放入同一次联合重验证。

### 4.3 InodeStateRecord 与 FileVersionRecord

本地 inode `n` 使用由 segment geometry 检查过的确定性 slot；超出 capacity 就不
生成 direct hint。相邻两条 64-byte records 为：

```text
InodeStateRecord {
    FileId,
    version,
    mode, uid, gid, nlink,
    atime,
    file_version_ref,
    flags
}

FileVersionRecord {
    FileId,
    version,
    size,
    blocks,
    mtime,
    ctime,
    layout_root
}
```

两条 record 在 RootAnchor odd window 内更新；reader 验证 FileId、version 和
`file_version_ref` 一致。普通 stat 不追 xattr、ACL、symlink payload 或 layout
payload。

## 5. Read admission、Gate 与读取协议

single-authority minimal profile 也初始化 runtime ServingGate，但它仍不是 durable
recovery authority。authority 必须先恢复 metadata，再初始化 RootAnchor，最后把
Gate 从 `ADMISSION_CLOSED` 发布成 `SERVING`。

每条 CLIENT_FS lane 在 client-owned header 中新增两个独占 cache lines：
`reader_active` 和 `captured_grace_sequence`。direct read 的固定协议是：

```text
store reader_active = ENTERING (release)
load current ServingGate
load READY RootAnchor with an even sequence
store captured_grace_sequence (release)
read and validate every dentry cell in the component chain
read InodeStateRecord and FileVersionRecord
reload the same RootAnchor sequence/payload
reload the same ServingGate
require gate state/incarnation/publication generation unchanged
store reader_active = INACTIVE (release)
return metadata
```

任何 malformed ref、odd sequence、Gate change、root change、tombstone、remote
FileId、capacity error 或 bounded retry exhaustion 都退出 admission 并回到 CXL
command。timeout 永远不构成 grace、reuse 或安全证据。

v1 segment 不复用 cell，因此 QSBR 尚不触发 foreground grace wait；保留正式
admission ABI 是为了后续 compaction 能在不改变 reader contract 的情况下等待
per-authority grace。host join 先完成 lane descriptor publication，再把 lane 放入
active membership；retire 先从 membership 移除，capture grace，等待旧 reader
退出，最后才允许未来 segment reuse。

## 6. Publication 与 syscall data flow

### 6.1 Mutation publication

`DashMapMetadataStorage` 安装一个可选 `MetadataPublicationSink`。durable WAL 或
lifecycle-authoritative mutation 已经成功并更新内存 after-image 后，在同一个
metadata mutation serialization 内向 sink 提交受影响的 DentryKey 与 local inode
after-images。batch create/remove 使用一个 RootAnchor odd/even publication batch，
不逐 record 打开 root。

发布顺序为 inode/file-version records 在前，dentry present 在后；remove/rename
用同一 odd window 发布 tombstone、replacement 和 inode after-image。publisher
失败只让相应 cell/root 保持不可接受并增加 failure counter；filesystem 语义仍由
原 authority state 和 CXL command 提供，不返回伪造 metadata。

authority 在 durable namespace recovery 完成后、ServingGate 开放前，在同一个
metadata mutation lock 内把完整 recovered namespace 的 dentry/inode after-images
重建进新的 segment generation，然后原子安装增量 publication sink。这样不存在
“snapshot 与 sink 安装之间漏 mutation”的窗口，且旧 namespace 第一次 lookup
也不需要 RPC/SQ/CQ。大 namespace 的 O(namespace) rebuild 成本属于 startup
观测项；不能用跳过重建换取运行期假阴性或 command fallback。

正常 mutation 在 authoritative boundary 发布；已有 mutation batch 已经覆盖当前
path 和最终 inode 时，response-side `register_path` 只返回已分配 offsets，不重复
打开 RootAnchor publication window。CXL lookup/create response 仍可附带
`DirectMetadataHint`，但 correctness 和 cold-path performance 不依赖它存在。

### 6.2 `stat(existing)`

`LegofsClient::stat` 保持现有 syscall 入口。`ServingClient::read_metadata` 在 CXL
variant 中先查 process-local hint：

- direct hit：返回经上述协议读取的 metadata，`READ_METADATA` opcode 不提交；
- definitive tombstone：返回 NotFound，opcode 不提交；
- no hint/stale：在同一次 syscall 内执行 bounded cold lookup；Hit/NotFound 同样不
  提交 opcode；
- unsupported/corrupt/probe-exhausted/root-or-gate-race：提交原 `READ_METADATA` CXL
  opcode；response 可刷新 hint。

create、lifecycle lookup 和 fused open 的 CXL response 同样可填充 hint。Legacy
tarpc variant 的类型和行为不变。

## 7. Fail-closed 行为

- ABI/generation/layout mismatch：启动或 direct reader fail closed。
- publication sequence odd、checksum/identity mismatch：不 spin 到 timeout；bounded
  retry 后使用 CXL command。
- segment/cell capacity exhaustion：停止为新 key 生成 hint，既不覆盖旧 cell，也不
  改变 POSIX errno。
- authority restart：旧 hint 因 Gate serving incarnation 或 segment generation 改变
  而失效；新 authority 在 Gate 开放前重建 `V=D` 的 runtime root。
- rename/hardlink：inode identity 与 namespace 解耦。每个 path component chain 都
  验证完整 parent FileId；remote-home 或 cross-authority 直接 fallback CXL command。
- publication 不是 durability proof；不增加 msync、persistence FENCE 或 foreground
  drain。

## 8. 观测闭环

每个 client evidence 增加：

```text
direct_metadata_attempts
direct_metadata_hits
direct_metadata_not_found_hits
direct_metadata_no_hint
direct_metadata_stale
direct_metadata_cold_attempts
direct_metadata_cold_hits
direct_metadata_cold_not_found_hits
direct_metadata_cold_fallbacks
direct_metadata_fallback_commands
direct_metadata_commands_elided
direct_metadata_read_ns
direct_metadata_gate_loads
direct_metadata_root_loads
direct_metadata_dentry_cell_loads
direct_metadata_inode_record_loads
```

authority audit 增加 publication batches、dentry/inode writes、registered hints、
capacity failures、publication failures 和 current high-water marks。runner 必须验证：

```text
commands_elided = hits + not_found_hits
cold_attempts = no_hint + stale
cold_attempts = cold_hits + cold_not_found_hits + cold_fallbacks
fallback_commands = cold_fallbacks
READ_METADATA candidate opcode count
    = baseline-equivalent demand - commands_elided (按完成工作量校验)
```

这些计数只写 process-local DRAM 或既有 release 边界，不为观测新增 CXL read、
persistence barrier 或 syscall command。

## 9. 测试与接受流程

1. codec/layout tests：offset disjoint、alignment、format/digest、fixed-width LE、reserved
   zero、bounds 和 generation rejection。
2. model/unit tests：hinted 与 cold create/read、authoritative empty-slot NotFound、
   tombstone、两条具有相同首 slot 的 collision chain、完整 recovery rebuild、
   unlink/recreate、file rename、directory rename ancestor、hardlink nlink update、
   concurrent root change retry、odd root、Gate change、remote-home、segment full 和
   restart stale hint。
3. real syscall equivalence：同一进程 create/write/close/stat direct hit；另一个 client
   rename/unlink/update 后第一个 client 不返回 stale metadata。
4. remote incremental build 和 Rust/Python contract tests；禁止本机重型构建。
5. 一次 candidate 2C1S metadata-smoke changed-path gate，再跑 2C1S tiny 全 phase
   correctness gate；两者要求 post-ready TCP/tarpc/fallback=0。
6. 漏斗式 paired metadata-smoke：一对出现明确正信号后扩到三对，再扩到五对。
   primary `mdtest-hard-stat` improvement 必须
   `> max(20%, 2*max(rMAD_baseline, rMAD_candidate))`；hard-write、
   hard-read、delete 和 tiny 总 wall 的 protected median regression均不超过 3%。
7. 接受后删除临时 A/B selector，保留 capability fail-closed，重跑 final 2C1S
   metadata-smoke 与 tiny，然后只提交本候选代码和测试，不 push。未接受则删除候选
   行为并保留可证明下一个瓶颈的观测字段。

## 10. 非目标与后续顺序

本切片实现一个固定 geometry、bounded-probe 的 cold hash lookup，但不实现动态
direct lookup tree、metadata compaction/reuse、cross-authority direct read、PREPARED
TxnMarker、V-before-D、MPI 或 direct CXL mmap。通过后按观测选择：

1. 若 stat command 已显著删除而 mutation 仍主导，执行 Task 7B authority-local V/D
   worker；
2. 若同一目录的 component probe 成为主要成本，在 unchanged RootAnchor sequence 下
   增加有界 prefix cache；不得放宽最终 Root+Gate 联合重验证；
3. 若 segment capacity/compaction 成为真实瓶颈，再实现 per-authority grace 后的
   segment rotation。
