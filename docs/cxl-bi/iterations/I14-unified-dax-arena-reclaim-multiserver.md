# I14：统一 DAX、owner-private arena、可证明回收与多 server

状态：`ACCEPTED`（协议与工作量）；短时 IO500 总分提升为 `INCONCLUSIVE`
日期：2026-08-15
对应问题：P02、P03、P04、P05、P06、P07、P10、P19、P20

## 1. 本轮结论

I13 的“小块走一次 Blob RPC”不再是生产设计。本轮把所有普通文件 payload 收敛为一个 DAX 数据面：

```text
read:  coherent publication -> read-only DAX mapping -> memcpy to user
write: owner-private unpublished DAX slot -> dirty spans -> one grouped commit
```

TCP 只传 metadata、授权、generation、commit/release 等控制信息。最终 1C1S、2C1S、2C2S extended
运行的 Blob read/write、staging 和 legacy payload 操作均为 0。这样没有“小块协议”和“大块协议”两套
coherence/persistency 状态，也不会让 loopback TCP 的偶然结果决定未来 CXL-NAND 架构。

本轮同时接受：

- 每 server、每 semantic size class 的 owner-private DAX arena；同一 fd 的 unpublished window 可原地累积；
- close/fsync 边界按 server 将多个 dirty candidate 合成一次 commit；
- completed read-unmap 后回收 immutable generation；不完整 release 永久 fail-closed；
- lifecycle state 使用一次 group delta frame，而不是每个内部事件一份 durable log；
- ordered-map delta 由线性 merge 生成；
- physical persist 先按设备 mapping alignment 扩展，再合并相邻区间；
- runner 默认 `32` 个 write arena slots、每 client `2048` 个 read-cache entries。

不接受：whole-file flush、47,008 B 物理 extent、512/1024 项会抖动的 read cache、以及只因当前 owner
相同就原地覆盖已 published 数据。

这些是本地 x86-64 file-backed、1 秒 stonewall 的 `INVALID` IO500 诊断。它们能裁决软件路径、相对
工作量和正确性，不能代表正式 IO500、真实 CXL 时延或 NAND/PLP 掉电性能。

## 2. 最小而完整的 write 协议

第一次需要该 size class 时，client 向目标 server 批量申请 private slots。之后普通 write 不搬运 payload：

```text
write/pwrite
  -> 从本地 per-server arena 取 unpublished slot
  -> mmap exact DAX grant
  -> 初始化新语义范围，或复制 published base 的未覆盖部分
  -> 用户 bytes 写入 private candidate，记录 dirty spans
  -> 同 fd 后续 write 继续原地改该 candidate

fsync/close/window-full
  -> 每 server 一次 grouped commit RPC
  -> BI acquire dirty cache lines
  -> persist 合并后的 physical ranges
  -> persist 一份 group state delta
  -> publish 64 B descriptors
  -> reply success
```

正常提交只保留一个有恢复意义的 durable state frame。诊断 trace 在内存缓冲，audit/退出时批量写；
只有 crash failpoint profile 保留同步证据。namespace metadata WAL 仍然存在，因为 create/unlink/rename
的 crash atomicity 不能由 cache coherence 替代，但不会为每条内部状态迁移重复记账。

I90 的分段计时显示，105 个 write groups 的 4.562 s 中，payload persist 为 3.189 s（69.9%），state
persist 为 1.088 s（23.9%）；prepare、publish 和 trace 合计不是主项。后续因此优化 persist 范围和
state delta，而没有继续发明 RPC variant。

## 3. 原地更新的严格准入

`owner` 只说明写入排序权，不自动说明没有旧 reader、旧 PTE 或 crash-visible 旧版本。当前规则是：

| 对象状态 | 是否原地写 | 原因 |
|---|---|---|
| 新分配、尚未发布的 slot | 是 | 没有 reader；未使用逻辑字节由初始化规则定义为 0 |
| 同一 owner/open 的 unpublished candidate | 是 | generation 尚未发布；close/fsync 前可累积 dirty spans |
| private candidate 中尚未使用的 tail | 是 | 先建立 POSIX hole/zero 语义，再直接填入新 bytes |
| immutable published generation | 否 | 可能仍被其他 client 的只读 DAX mapping 引用 |
| 已 retire 且最后一个 reader 完成 unmap | 可回收后写 | 先清 descriptor/reuse guard，再以新 generation 分配 |
| release 丢失、unmap 不完整或 restart 无法证明 | 否 | generation 进入 unsafe guard，禁止复用 |

因此当前最简正确方案是“private 内原地、published 后 COW”。若未来要原地覆盖 published extent，必须
先同时建立：所有 host mapping revoke/ACK、reader epoch 清空、写者 fencing，以及可恢复的 undo/redo
原子性。仅为了省一次 copy 加入这四套机制不符合当前收益证据，也不符合奥卡姆剃刀。

## 4. Read lifetime 与回收

server 现在区分 active read leases、已完成 release tombstone 和 unsafe generations：

```text
publish immutable generation
  -> one or more read-only grants
  -> client munmap
  -> batched release(completed=true)
  -> last active reader leaves
  -> retired generation becomes reusable
```

若 client 报告 `completed=false`、连接中断或 server 重启时无法证明旧 mapping 已失效，则保留 reuse guard；
不能用 timeout 猜测 PTE 已消失。I90 结束时 1,980 个 direct-mapped generation 不能复用；I93 在相同
测试族下得到 `direct_mapped=0`、`reusable=2042`，且无 pending/quarantine。最终各 topology 也均为
`direct_mapped=0`、无 pending arena slot。

read cache release 从逐 mapping RPC 改为有界批量。容量 sweep 证明容量必须覆盖当前 working set：

| 2C1S 配置 | rnd4K read GiB/s | release RPC / leases | 结论 |
|---|---:|---:|---|
| 512 entries，I105 | 0.002994 | 1686 / 3298 | 驱逐抖动，拒绝 |
| 1024 entries，I103 | 0.024185 | 152 / 2796 | 小工作集可用 |
| 1024 entries，I106 | 0.007082 | 660 / 3304 | 大工作集仍抖动，拒绝默认 |
| 2048 entries，I104 | 0.024703 | 144 / 3174 | 无逐项驱逐 |
| 2048 entries，I107 | 0.024463 | 148 / 3050 | 复测稳定 |
| 4096 entries，I99 | 0.024236 | 146 / 3304 | 控制工作量无进一步收益 |

因此 2048 是当前 bounded workload 下最小的无抖动容量；4096 只把常驻 mapping 上限翻倍。

## 5. 粒度实验与否决

### 5.1 47,008 B 不是合适的 physical extent

把 IOR-hard 的 47,008 B 直接作为 semantic/physical extent 后，I94 的 hard-write 从 I93 的
0.046763 降到 0.005836 GiB/s。根因不是 COW，而是 512 个 operation-sized mapping 分别触发 page
对齐 persist，控制与持久化次数远高于 useful data。

backend 现已先把 logical dirty range扩到 `map_alignment`，再合并 physical intervals；I95 hard-write
恢复到 0.035663 GiB/s，但 read mapping/acquire 数仍过高，因此仍拒绝 47,008 B 物理 extent。当前保留
通用 4 KiB / 512 KiB / 1 MiB semantic classes；下一步应把“47,008 B 冲突 interval”与“512 KiB backing
extent”分离，而不是让 benchmark record size决定物理布局。

### 5.2 whole-file flush 不是 batch

把一个 group 改成对整个 pool/file 做一次 `fdatasync` 会把本不 dirty 的 arena slot 和 padding 纳入
durability 工作量。它减少 syscall 数却增加实际 flush bytes，已撤回。正确 batch 是合并本 group 的
page-aligned dirty physical intervals，不能用更大的 flush scope 伪装成 group commit。

### 5.3 arena 深度不是越大越快

在相同 linear-delta、4096 read cache 下，64/128/256 slots 的 bounded SCORE 分别为
0.336491/0.315822/0.306050；backend live extents 为 3378/4096/5632。256 能提高某些 random-write
瞬时吞吐，却扩大后续 working set、state 和内存压力。

最终将 read cache固定为 2048 后，32-slot 三次 2C1S 为 0.425602、0.376276、0.372976，中位
0.376276；64-slot 两次为 0.346250、0.331274，中位 0.338762。32-slot 中位高 11.1%，状态更小，故
恢复 32 为默认。这里报告完整样本，不挑最高一次。

## 6. state delta 的实际收益

旧 `changed_map` 先复制所有 key 到集合，再对每个 key 做多次树查找。现在直接线性 merge 两个有序
`BTreeMap` iterator，输出相同 insert/update/remove delta，不改变恢复格式或 durability point。

对恰好同为 2,008 items 的 I93 与 I110：

| 指标 | I93 | I110 | 变化 |
|---|---:|---:|---:|
| state persist | 1.475 s | 0.822 s | -44.3% |
| grouped commit total | 6.111 s | 4.753 s | -22.2% |
| pending/quarantine | 0 | 0 | 不变 |

这项优化不增加协议状态，属于本轮最明确的热路径收益。

## 7. 最终 topology gate

最终默认为 `write arena=32`、`read cache=2048`：

| topology | 结果目录 | SCORE | DAX write/read ops | Blob write/read |
|---|---|---:|---:|---:|
| 1C1S | `I113-final-arena32-cache2048-1c1s-r1-bundle` | 0.242413 | 104 / 1921 | 0 / 0 |
| 2C1S | I110--I112 三次中位 | 0.376276 | 每轮约 196--202 / 2096--2288 | 0 / 0 |
| 2C2S | `I114-final-arena32-cache2048-2c2s-r1-bundle` | 0.354011 | 200 / 2160 | 0 / 0 |

2C2S 两个 server 都有真实数据、namespace 和 durable commit 活动：server 0 为 98 write/291 read，
server 1 为 102 write/1869 read；两边 pending、quarantine 和 direct-mapped 均为 0。这证明多 server
协议、每 server DAX device、arena、read cache 与 cleanup 均可用。

它没有证明横向扩展。当前 lifecycle 文件按 pathname 选择一个 server，因此单个 hot shared file
不会按 logical range 条带化；本轮 server 1 的 read ops 是 server 0 的约 6.4 倍。2C2S 单次 SCORE 也
没有稳定超过 2C1S 中位。下一轮必须测并优化 range-aware placement，不能把“两个 server 都非零”写成
“性能已线性扩展”。

## 8. 正确性与回归门禁

- Python runner/tool tests：135/135；
- Rust workspace：296 passed、2 ignored；
- direct read generation 在最后 trusted unmap 后回收；incomplete/lost release fail-closed；
- lazy arena slot 第一次使用会构造完整 semantic candidate，不暴露复用残留；
- persist-before-state、state-before-publication 顺序不变；
- exact syscall interception census 通过，LegoFS-owned forward 为 0；
- final 1C1S、2C1S、2C2S 均为 runner `accepted`，22 个 extended phase 完整；
- Blob/staging/legacy、payload checksum、protocol error、pending、quarantine 和残留进程均为 0。

## 9. 下一轮入口

当前第一瓶颈仍是 grouped commit：最终 2C1S 每次约 2,000 items 只形成约 105--109 个 group，但
payload persist 和 state persist 仍占绝大多数时间。下一轮按以下顺序推进：

1. 将 semantic conflict interval 与 backing extent 分离；IOR-hard 相邻 47,008 B write 可并行，仍在
   512 KiB private backing extent 内合并。
2. lifecycle placement 从 pathname-only 改为 `(file_id, logical range shard)`；先让 single shared file
   利用两个 server，再讨论更多 server。
3. 只记录 group/operation durability delta，继续压缩 state frame；不恢复逐事件 durable trace。
4. small file 仍走 DAX，但多个 immutable 4 KiB object 共用较大 segment/descriptor；不回到 Blob。
5. measured persistence-domain 支持后再分离 V/D；当前 file-backed durable-write profile继续保持
   data durable -> state durable -> publication -> syscall success。
