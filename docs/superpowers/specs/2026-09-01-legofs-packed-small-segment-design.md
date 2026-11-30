# LegoFS Packed Small-Segment Write Path Design

状态：已确认，待实施
日期：2026-09-01
范围：LegoFS；不修改 QEMU、CXLMemSim、Linux、固件或 CXL 硬件协议

## 1. 决策与依据

下一项写路径优化采用 **packed DAX `SegmentArena`**。它把物理 mapping/allocator
粒度与 4 KiB 小对象粒度分开：一个 mapping-aligned CXL segment 承载多个独立、不可变的
4 KiB object cell，而不是让每个小对象独占一个 mapping envelope。

选择这一项不是根据理论推测。当前 2C1S product metadata-smoke 中：

- `mdtest-hard-write` 为 `0.000868 kIOPS / 75.5617 s`；
- 两次首次 arena refill 共申请 64 个 4 KiB slot；
- `arena acquire` 为 `42.820 s`，其中 backend reserve 为 `42.748 s`；
- provider persistence 为 `42.570 s / 3 barriers / 20 KiB`；
- foreground V/D dependency wait 只有 `3.940 s`；
- direct-write grouped commit 只有 `0.712 s`。

因此首次物理 provisioning 相当于该 phase wall time 的约 56.7%，是下一刀最大的、
可由 LegoFS 消除的同步工作。先做 V-before-D 最多只能作用于较小的 3.940 秒部分，不能解释
或消除 42.748 秒 allocator wait。

以下方案被明确否决：

1. 调小 arena refill。它会把一个大等待变成更多小等待，并增加 command/barrier 数。
2. 只在 benchmark 前预热独立 extent。它把等待移到启动阶段，仍保持一个 4 KiB object
   占用一个 2 MiB envelope 的空间和 descriptor 放大。
3. 提高 `max_extents`、缩小 descriptor 或提前复用 mapped generation。它们不删除物理
   provisioning，也会削弱恢复或 lifetime 证明。
4. 修改 QEMU/CXLMemSim persistence、BI、fence pipeline 或 cacheline 行为。平台在本阶段冻结。

## 2. 目标与非目标

### 2.1 本阶段目标

- 通用 `1..=4096 B` semantic class 使用 packed DAX cells；不得识别 3901 B、IO500
  pathname、phase 名或 client 数。
- 第一次小文件 write syscall 不执行 per-object backend allocator persist。
- 一个 process/authority 对一个 active segment 只建立一次 writable mapping；cell grant
  不触发动态 mmap/munmap。
- payload 仍只走 CXL load/store 语义；control command 仍走已接通的 CXL SQ/CQ，steady-state
  不得回退 TCP、Blob 或 staging。
- 保留 private write、immutable publication、generation validation、read lifetime 和
  fail-closed reuse。
- 保留当前 `D_BEFORE_V` provider profile，先独立裁决 provisioning 优化；V-before-D、
  dependency batching 和 precise fsync target 是后续独立候选。

### 2.2 非目标

- 不在本阶段实现跨 authority transaction、MPI transport、application `MAP_SHARED`、
  partial-segment compaction 或 physical takeover adapter。
- 不改变大于 4096 B 的现有 adaptive DAX path。
- 不用 DRAM/Blob/TCP 建立第二套 small-file payload path。
- 不把 runtime segment/cell publication 当作 recovery authority。
- 不用 timeout、mapping loss 或 lifecycle `STOPPED` 证明 segment 可安全复用。

## 3. 不变量

1. **逻辑与物理解耦。** `extent_id`/object generation 是文件版本身份；
   `(segment_id, segment_generation, cell_index, cell_generation)` 是物理位置身份。二者不能
   再由同一个整数隐式表示。
2. **published cell 永不原地修改。** update 总是写新 cell，publish 新 object generation，
   再 retire 旧 cell。
3. **每 cell 独占 4 KiB page。** 两个 object 不共享 cacheline 或 page；BI acquire、payload
   persist 和 local protection 都以 cell 内实际 dirty range为输入。
4. **一个 active write segment 只有一个 owner。** authority 不把同一 active segment 的
   writable cells 授给不同 process owner。
5. **mapping envelope 不等于授权范围。** grant 同时携带 aligned segment mapping 和精确
   `data_offset/data_length`；client 只能访问获授 cell。
6. **runtime grant 受当前 ServingGate 保护。** durable identity 不嵌入当前
   `ServingIncarnation`；每次 grant 使用和 publication 解引用都必须处于并重新验证当前 gate。
7. **V/D 语义不变。** 本阶段 payload durable、lifecycle commit durable 之后才 publish V，
   所以恢复仍重建 `V=D`。
8. **reuse 必须 forward-only。** 在任何重叠 reader lifetime 中，
   `(segment_id, segment_generation, cell_index, cell_generation)` 不可 ABA；安全性来自 composite
   generation、authority-local grace 和 reuse discipline，而不是宣称某个有限位宽字段永不回绕。
   sanitize 已开始后只能完成 `CLEAN_FREE` 或进入 quarantine，不能重新发布旧 generation。
9. **timeout 不是安全证据。** 超时只能 fail closed；clean unmap/grace 或正式 physical
   isolation certificate 才能解除旧 writer/mapping 风险。

## 4. 物理布局

新增显式 pool layout v7；v6 不被静默重新解释。v7 在同一 CXL data pool 内建立两个不重叠区：

```text
pool header/control tables
small-segment area
general variable-extent area
```

格式参数如下：

- `cell_bytes = 4096`；
- `segment_bytes = max(2 MiB, map_alignment)`，且必须是 `map_alignment` 和 4096 的整数倍；
- format 输入为 `pool_partition_length`、`max_general_extents` 和 `small_segment_count`；默认
  `small_segment_count = floor(pool_partition_length / (2 * segment_bytes))`；
- operator/runner 可以在 format 时显式覆盖 `small_segment_count`，但它属于 layout digest，
  运行中不能改变；
- 剩余 data area 继续服务现有 medium/large variable extents。

geometry 按固定顺序计算，避免 header/data 的循环定义：先由上述 format 输入得到 small-cell 数和
physical/publication descriptor counts，再计算并对齐 header，最后令
`general_data_bytes = pool_partition_length - header_bytes - small_segment_count * segment_bytes`。
`general_data_bytes` 必须至少容纳一个 mapping-aligned general extent，否则 format 失败。

当前平台 `map_alignment=2 MiB`，所以一个 segment 有 512 个 4 KiB cells。segment DPA
由 `(pool base, segment_id)` 确定，不为每个 cell 建立 physical extent descriptor。header 分别保存：

- physical descriptor count：只覆盖 general extents；
- small segment count、offset、bytes 和 cell geometry；
- publication descriptor count：覆盖 small cells 与 general extents；
- format checksum/layout digest。

每个 small cell 有一个固定的 64 B runtime publication slot，位置由
`segment_id * cells_per_segment + cell_index` 确定。publication table 是 runtime state；
durable lifecycle log/object reference 才是 recovery authority。

fresh format 要求 small-segment area 已被平台 provisioning 为零。format 的既有 pool-header
durability cut 一次写入完整 v7 geometry；不会为每个隐式 segment 或 cell 写 descriptor。clean
restart 只验证 geometry 和恢复 durable refs，不重新持久化整张 segment 表。

## 5. 组件边界

### 5.1 `SmallSegmentPool`

在 `legofs-common` 新建独立模块，负责：

- v7 geometry 验证和 segment/cell offset 计算；
- segment claim、cell allocation bitmap 和 generation；
- coherent acquire、payload range persist 和 full-segment sanitize；
- publication-slot 定位；
- audit counters。

它只依赖 CXL pool mapping、range-persist provider 和 durable segment snapshot 接口，不依赖
pathname、IO500、client RPC 或 metadata storage。

### 5.2 `LifecycleStore`

`LifecycleStore` 继续负责 object version、file layout、commit order 和 reader lifetime。它新增
physical placement，但不接管 segment 内的字节访问：

```rust
enum LifecyclePhysicalRef {
    LegacyWindow { window_id: u64, block_index: u32 },
    SmallCell(SmallCellRef),
}

struct SmallCellRef {
    segment_id: u64,
    segment_generation: u64,
    cell_index: u32,
    cell_generation: u64,
}
```

`ExtentRecord` 和 `LayoutRecord` 的新 durable 版本携带 `LifecyclePhysicalRef`。旧 snapshot/log
通过显式版本转换为 `LegacyWindow { window_id=extent_id, block_index=0 }`，不会靠 serde 缺省值
猜测物理身份。

### 5.3 client `SegmentMappingCache`

每 process、每 server 建立一个全进程有界 cache，key 为：

```text
(region_id, segment_id, segment_generation, access_mode)
```

首次使用 active segment 时 mmap 一次完整 aligned envelope。未授权 cell page 为 `PROT_NONE`；
grant 后目标 page 变为 `PROT_READ|PROT_WRITE`；commit/unmap handoff 后变为只读或 `PROT_NONE`。
这属于 Linux page protection，不需要新增 CXL/QEMU/CXLMemSim 能力。cache eviction 必须先满足
没有 pending cell，并成功完成本机 unmap；失败则 quarantine，不得猜测成功。

## 6. CXL serving ABI

`LifecycleDirectGrant` 与 read snapshot entry 增加明确 placement：

```rust
struct LifecycleMappingPlacement {
    mapping_offset: u64, // aligned segment base
    mapping_length: u64, // complete segment envelope
    data_offset: u32,    // cell offset relative to mapping base
    data_length: u32,    // 1..=4096 for SmallCell
    physical: LifecyclePhysicalRef,
}
```

所有算术均 checked：

```text
mapping_offset % map_alignment == 0
mapping_length % map_alignment == 0
data_offset % 4096 == 0
data_offset + data_length <= mapping_length
mapping_offset + mapping_length <= negotiated region range
```

legacy grant 使用 `data_offset=0`。CXL SQ/CQ codec、layout digest 和 capability bit 显式升级；
同一 session 不允许一端按旧结构、另一端按新结构解码。TCP legacy codec 只用于已有非-serving
兼容测试，candidate 的 changed-path evidence 必须证明 small-cell syscall 全部由 CXL command 承载。

## 7. 状态机

### 7.1 Segment

```text
CLEAN_FREE
  -> ACTIVE_APPEND(owner, segment_generation)
  -> SEALED_LIVE
  -> RETIRED
  -> SANITIZING
  -> CLEAN_FREE(next generation)

任意不确定 cut -> QUARANTINED
```

- claim `CLEAN_FREE -> ACTIVE_APPEND` 在首个 writable mapping 发放前写入一份 durable segment
  lease；同一 owner 可连续取得 cells，不再产生 allocator barrier。
- segment 填满、owner clean close 或 authority 决定轮换时进入 `SEALED_LIVE`；已发布 cells
  仍可读，segment 不再发新 writable grant。
- 只有所有 cells 都不再被 published/prepared root 引用，且对应 authority-local reader grace
  完成后，才能进入 `RETIRED`。
- sanitize 覆盖完整 segment 并取得 persistence completion 后才发布下一 generation 的
  `CLEAN_FREE`。

### 7.2 Cell

```text
FREE
  -> GRANTED(owner, gate, cell_generation)
  -> WRITTEN
  -> DURABLE
  -> PUBLISHED_IMMUTABLE
  -> RETIRED
  -> FREE(next cell_generation)

不确定 writer/mapping -> QUARANTINED_WITH_SEGMENT
```

`GRANTED/WRITTEN` 是 runtime state。只有包含 `SmallCellRef` 的 dependency-closed lifecycle
commit 才使 cell 成为 recovery 可接受的 object。crash 时没有 durable object ref 的 cells 被忽略，
但旧 active segment 在 clean-stop/physical-isolation 证明前仍整体 quarantine，避免旧 mapping 写入
已重新分配 page。

## 8. syscall 数据流

### 8.1 首次 small write

```text
write/pwrite
  -> canonical semantic class 1..=4096
  -> CXL acquire-cells command
  -> authority claim/reuse owner ACTIVE_APPEND segment
  -> runtime bitmap 分配 cell，返回 mapping placement
  -> client mmap segment（仅首次）并授权目标 page RW
  -> zero/full-overwrite initialization
  -> memcpy user payload 到 cell，记录 dirty spans
  -> syscall 保持现有 visibility 行为
```

如果 owner 已有 active segment，`acquire-cells` 不执行 backend allocation、range-persist 或
lifecycle durable append。只有第一次 claim 一个 clean segment 时记录一次 durable segment lease；
该成本按 segment 的 512 cells 摊销。

### 8.2 close/fsync/group commit

```text
client local writeback/fence dirty cell ranges
  -> page protection 撤销 RW
  -> one CXL grouped commit
  -> authority BI/coherent acquire exact dirty ranges
  -> provider persist merged payload ranges（D_BEFORE_V）
  -> one lifecycle state delta 写入 object refs/layout
  -> publish per-cell 64 B descriptors
  -> completion
```

不同 cells 的 payload prepare/persist 不因 whole-file lock 串行；同一 file 的最终
`FileVersionRecord`/layout publication 仍排序。普通 unlink 可在 namespace V 后返回，但 cell/segment
physical reuse 必须等待 durable reclaim dependency 和 reader grace。

### 8.3 direct read

read snapshot 的 layout entry 携带 `SmallCellRef` 和 mapping placement。reader 先进入 authority-local
read admission/QSBR，再验证 ServingGate，读取 publication descriptor 和 payload，重新验证
descriptor/root/gate 后返回。payload 直接从共享 CXL mapping memcpy 到用户 buffer；不新增 read RPC。

## 9. 恢复与错误处理

recovery 按以下顺序执行：

1. 验证 v7 pool geometry、format generation 和 region partition；不匹配则 fail closed。
2. 读取 lifecycle durable continuous prefix；在第一个 invalid/hole 停止。
3. 接受 dependency-closed 的 committed `SmallCellRef`，重建 file layouts 与 cell occupancy。
4. 清空并重建 runtime publication table，使 `V=D`。
5. 对旧 `ACTIVE_APPEND`/runtime-only cells：
   - clean restart authorization 证明旧 writer/mapping 已结束时，sanitize 后回收；
   - fenced takeover 只接受 `PhysicalIsolationCertificate`；
   - 没有证据时整个 segment 保持 quarantine。
6. 完成 authority-local grace、发布新 roots/markers 后，才打开新的 ServingGate。

payload durable 但 lifecycle commit 缺失时，它只是 durable orphan：不可被 layout 引用，可以在安全
sanitize 后回收。lifecycle commit 指向未完成 payload durability 是 corruption，authority 不得进入
SERVING。

## 10. 观测与可证伪门禁

新增每 phase/authority counters：

- `small_segment_claims`、`small_segment_claim_persist_ns`；
- `small_cell_grants/commits/retires/reuses/quarantines`；
- `small_cell_payload_bytes/persist_bytes`；
- `small_segment_dynamic_mmaps/munmaps/cache_hits`；
- `small_segment_sanitize_bytes/barriers`；
- `small_cell_allocator_persist_barriers`；
- `legacy_arena_backend_reserve_calls/ns`。

candidate 的 2C1S metadata-smoke 必须满足：

```text
small_cell_grants > 0
small_cell_commits > 0
small_cell_allocator_persist_barriers = 0
legacy_arena_backend_reserve_calls = 0  // 对 1..=4096 B changed path
dynamic_mmap_calls <= 实际映射的 owner segments
SQE = CQE
post-ready TCP/tarpc/blob/staging fallback = 0
foreground checkpoint stall/wait = 0
```

计时区间必须区分 exclusive 与 nested；arena、provider、lifecycle state、CQ wait 的百分比均以同一
phase wall 或明确标注的 aggregate-rank wall 为分母，不能把 summed-rank duration 当作单 rank wall。

## 11. 验证顺序与接受线

1. Rust unit/property tests：geometry、offset bounds、cell bitmap、generation ABA、segment rollover、
   grant codec、legacy conversion、publication validation。
2. crash-cut tests：segment claim 前后、cell write 后/commit 前、payload D 后/state 前、state 后/
   publication 前、restart active segment、sanitize 中断。
3. syscall probe：create/open/write/pwrite/fsync/close/read/stat/unlink，验证 payload、size、跨 process
   visibility、unlink-open 和复用后无旧数据。
4. 单次 remote 2C1S metadata-smoke pilot；若 changed counters 为零或 primary 无明显正信号，停止
   扩样本并修正路径。
5. 同一 payload、交替顺序的 paired metadata-smoke；primary 为 `mdtest-hard-write`，protected 为
   `mdtest-hard-stat` 和 `mdtest-hard-read`。
6. candidate 通过性能线后运行新鲜 2C1S tiny 全 13 phases、`invalid=false`、RISC-V verifier `[OK]`。
7. 通过 2C1S 后才扩到 4/6 clients；10C1S full standard 属于后续 scale gate，不用较小结果冒充。

统计定义保持既有确认：

```text
rMAD = 1.4826 * MAD / median
primary improvement > max(20%, 2 * rMAD)
protected median regression <= 3%
```

噪声、竞态或 host stall 使结果不能裁决时标记 `INCONCLUSIVE_RACE` 并重跑；不放宽阈值。
所有正式 evidence 必须记录完全相同的 QEMU、CXLMemSim、kernel、firmware 和 workload hashes。

## 12. 交付边界

只有同时满足 correctness、changed-path、performance 和 unchanged-platform 四类证据，代码才可接受
并提交。提交只包含 LegoFS 代码、测试、runner/analyzer 工程改动；本 spec 和实施计划按用户要求保留
为未提交文档，不 push。

若 packed path 未达到接受线，候选代码不得提交。保留测量产物和根因报告，然后根据新的最大 exclusive
bucket 决定下一项；不得用 V-before-D、QEMU 调参或更改 workload 同时掩盖本候选的负结果。
