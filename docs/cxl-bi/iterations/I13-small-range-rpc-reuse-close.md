# I13：4 KiB 单 RPC、未映射复用与 close RTT 消除

状态：`ACCEPTED`（本地 x86-64 file-backed 基线；BI guest 性能待复测）
日期：2026-08-15
对应问题：P02、P04、P06、P11、P16、I10

## 1. 本轮结论

本轮按三个可独立比较的候选依次推进，没有把它们混成一次不可归因的修改：

1. `I37`：小于等于 4 KiB 的 lifecycle I/O 改为 server-owned 单 Blob RPC；
2. `I38/I39`：只复用从未映射的小 Blob generation；
3. `I41--I43`：删除 lifecycle close 的只读 durability 确认 RTT。

大 range 的 private COW、direct mapping、BI seal、persist-before-publish 和 coherent read descriptor
均未改变。最终 2C1S quick 三次中位数相对原始 direct 基线提高 11.0%；匹配命中的完整 22-phase
profile 提高 3.4%。1C1S 基本持平，因此结论是减少网络控制往返有效，而不是“Blob 总是比 DAX 快”。

这些均是 1 秒/15 秒有界开发 profile，IO500 正确标记为 `INVALID`；本文报告的是同机相对性能和
工作量，不是正式 IO500 成绩，也不是 CXL/NAND 硬件性能。

## 2. 修改前的实际路径

原小写路径：

```text
operation-id batch cache
  -> prepare-direct RPC
  -> mmap unpublished candidate
  -> copy useful bytes
  -> munmap (software fence)
  -> finish-direct RPC
  -> payload persist + durable state + publish
  -> close dirty-size update
  -> lifecycle_file_info confirmation RPC
```

3,901 B 与 4 KiB 在修改前还继承较大 canonical range。数据很小，但至少两次 write 控制 RTT、mapping
以及 close 确认不随 useful bytes 缩小。已有 COW 已经避免两个 writer 原地争夺同一 payload cache
line，因此不需要再加第二套 per-writer log；真正应删的是小操作上的固定控制成本。

## 3. I37：通用 small-range 单 RPC

### 3.1 粒度

文件第一次数据 I/O 固定 range class：

| 第一次 I/O 大小 | semantic range |
|---:|---:|
| `<= 4 KiB` | `4 KiB` |
| `> 4 KiB && <= 64 KiB` | `512 KiB` |
| `> 64 KiB` | `1 MiB` |

粒度一旦建立便从 authoritative lifecycle file info 读取，不随以后某次 syscall 改变。这避免同一文件
出现重叠但不同解释的 range key。该分类是通用 size class，不包含 3,901 B、47,008 B 等 benchmark
特判。

### 3.2 状态与持久化

`lifecycle_write_blob_atomic` 在一个 RPC 内执行：

```text
reserve -> prepare -> partial Blob store -> payload persist
        -> commit -> durable publish -> reply
```

reserve 到 commit 的 state-log frame 在该 RPC 内不单独形成外部 durable success；payload 先进入声明的
persistence domain，最终 publish frame 才成为 durable authority。崩溃时只允许：

- durable old layout；或
- payload、commit 和 publication 完整的新 layout。

没有 durable lifecycle 引用的 backend allocation 由 recovery 当作 orphan 回收。lost reply 仍使用稳定
operation ID 查询 terminal status。failpoint/proof profile 保留旧阶段式协议，不通过生产 fused path
伪造中间 crash cut。

该路径使用 `LIFECYCLE_NO_PAYLOAD_CHECKSUM`。checksum 没有承担 owner、publication、durability 或
recovery 职责；应用数据 oracle和元数据 log integrity 均保留。

读策略也按边界分离：4 KiB range 用一次 Blob read RPC；较大 range 继续 direct read，热 generation
继续通过本地 coherent descriptor 达到零 per-read RPC。

### 3.3 测量

2C1S quick 五次 direct 基线 `I30`：

```text
0.126405  0.176648  0.152433  0.136179  0.128194
median=0.136179, MAD=0.009774
```

小 Blob 三次 `I37`：

```text
0.142895  0.135032  0.150006
median=0.142895, MAD=0.007111
```

aggregate 为 +4.9%。目标 phase 中，IOR random-4K read 提高 71.1%，MDTest hard read 提高 35.1%，
random-4K write 提高 4.2%，MDTest hard write基本持平。direct-mapped extent 从约 310 降到 108--116；
小对象改由 Blob accounting 明确计数，没有进入 legacy/staging fallback。

## 4. I38/I39：只复用 never-mapped small generation

### 4.1 准入条件

被替换或 unlink 的 extent 只有同时满足以下条件才自动转为 Free：

```text
state == Retired
direct_mapped == false
live_lease == false
owner == 0
published == false
range.length <= 4096
```

新 reserve 复用时在任何 grant/store 前清零整个新 semantic range。重启时，Free 对应的 warm backend
allocation可以作为 orphan 被释放；durable extent generation/reusable 集合仍保留，下一次 reserve
重新分配并再次清零。曾 direct-map 的 generation 不因“当前 owner”或超时而复用。

### 4.2 测量

`I38` quick 三次为 0.168634、0.142948、0.140199，中位数 0.142948，MAD 0.002749。中位性能与
I37 基本相同，但离散度下降；最终状态约为 120 个 Free small slots 加 112--115 个 mapped retired
extents，而不是让每次 create/delete 单调消耗 descriptor。

`I39` 完整 find-valid：

- 指标 0.212745；find 命中 10/2/2；
- Blob write/read 为 1,098/1,058 ops；direct write/read 为 908/792 ops；
- 1,018 Free small + 908 mapped retired = 1,926 live backend descriptors；
- payload checksum scans/bytes 为 0，无 pending、quarantine、protocol error 或残留进程。

这关闭了“删除后小对象仍永久消耗新 descriptor”的问题，但没有关闭峰值 live-object 压力。1,018 个
同时存在过的小对象仍需要 1,018 个 physical descriptors；正确终态是 packed object segment，而不是
把 descriptor 上限从 2,048 改大。

## 5. I41--I43：删除重复 close 确认

生命周期 write 返回前已经完成 payload persist、durable lifecycle publication；dirty size 在 close 时
通过 metadata WAL 更新。旧代码随后再调用只读 `lifecycle_file_info`，既不 flush 数据也不推进 durable
prefix，只增加一次 TCP RTT，并且对 open-but-unlinked fd 语义不自然。

现在 lifecycle close 不再发送该确认；legacy profile 仍执行其实际 fsync。实现过程中曾尝试同时删除
显式 `fsync()` 的 metadata readback，但双 client range-version 测试立即发现一个 fd 看到 stale size
`0` 而非 `5`。因此该修改被撤销：fsync readback 当前承担跨 writer size coherence，不能与 close 的
重复 durability query 混为一谈。

2C1S quick：

| 组 | 三次结果 | median | MAD |
|---|---|---:|---:|
| I38，保留 close query | 0.168634 / 0.142948 / 0.140199 | 0.142948 | 0.002749 |
| I41，删除 close query | 0.151114 / 0.151439 / 0.144316 | 0.151114 | 0.000325 |

相对 I38 提高 5.7%，超过该基线按 `2*MAD/median` 得到的 3.85% 噪声门槛；相对原始 I30 中位数累计
提高 11.0%。

1C1S 从 I40 的 0.101672 到 I42 的 0.104457（+2.7%），与更早 I35 的 0.104632 基本相同。一次本地
loopback RTT 对单 client 不是稳定主导项，而 2C1S 的竞争路径获益明显。

完整 find-valid 22-phase 对照如下。IOR 为 GiB/s，其余为 kIOPS：

| phase | I39 | I43 | 变化 |
|---|---:|---:|---:|
| ior-easy-write | 0.034471 | 0.024479 | -29.0% |
| ior-rnd4K-write | 0.000187 | 0.000185 | -1.1% |
| mdtest-easy-write | 0.063725 | 0.063386 | -0.5% |
| ior-rnd1MB-write | 0.026362 | 0.025951 | -1.6% |
| mdworkbench-create | 0.023369 | 0.025200 | +7.8% |
| find-easy | 44.417903 | 37.087992 | -16.5% |
| ior-hard-write | 0.000979 | 0.001001 | +2.2% |
| mdtest-hard-write | 0.014078 | 0.015019 | +6.7% |
| find | 49.296632 | 47.717393 | -3.2% |
| ior-rnd4K-read | 0.037489 | 0.035427 | -5.5% |
| ior-rnd1MB-read | 1.647430 | 1.408731 | -14.5% |
| find-hard | 11.853959 | 10.326082 | -12.9% |
| mdworkbench-bench | 0.049058 | 0.050961 | +3.9% |
| ior-easy-read | 1.444885 | 1.498852 | +3.7% |
| mdtest-easy-stat | 11.947476 | 7.866341 | -34.2% |
| ior-hard-read | 0.383633 | 0.411342 | +7.2% |
| mdtest-hard-stat | 6.550956 | 17.601748 | +168.7% |
| mdworkbench-delete | 0.071855 | 0.065813 | -8.4% |
| mdtest-easy-delete | 0.064541 | 0.064621 | +0.1% |
| mdtest-hard-read | 3.569785 | 4.573551 | +28.1% |
| mdtest-hard-delete | 0.063146 | 0.070988 | +12.4% |
| ior-rnd4K-easy-read | 2.050026 | 2.070698 | +1.0% |
| bounded SCORE | 0.212745 | 0.219995 | +3.4% |
| bounded SCOREX | 0.200607 | 0.201183 | +0.3% |

单次 phase 仍有明显抖动：I43 的 easy write、easy stat、find 和 random-1MiB read 低于 I39，不能把
每项变化都归因于 close。这里接受的是被证明冗余的 1 RTT 删除、quick 三次中位数及完整 correctness
保持，而不是宣称所有 phase 都加速。

## 6. 正确性门禁

- Rust：client 31 passed/2 ignored、common 177 passed、server 37 passed；
- Python runner/tool：130 passed；
- small Blob crash/reopen、旧/新 layout 原子可见、lost reply status replay；
- Free generation 重启后局部写不暴露旧 byte；
- direct-mapped extent 仍要求 hardware revoke/fence，不能软件复用；
- 2C1S complete profile 22/22 sections，find 10/2/2；`io500-verify` 确认 hash 正确并按预期报告
  bounded run 为 INVALID（rc=1），本地 runner verdict 为 accepted；
- strict syscall census 的 forbidden LegoFS forward 为 0；
- checksum failure、pending operation、quarantine、RAS delta 和残留进程为 0。

I43 最终有 1,026 Free small generation、907 mapped retired generation，共 1,933/2,048 descriptors；
backend allocated 757,604,352 B。该接近容量上限的事实作为下一轮硬约束保留。

## 7. 决策与下一轮

三个候选均进入当前本地基线：small path 删除 mapping 和一个串行 RPC，never-mapped reuse 删除无依据
的 lifetime 保守性，close 删除不承担语义的确认 RTT。没有新增 fallback 或 coherence state。

下一轮不应直接把 `owner` 等同于“可以原地写”。最高收益且状态更简单的方向是：一个 open/owner
在 unpublished candidate 上累积多个 delta，`fsync/close` 一次 persist+publish；owner grant 按
file/range epoch 缓存，仅 writer handoff 才通信。published in-place 只有在 remote reader/PTE 已 revoke、
无共享 mapping、crash redo/undo 已建立时才可能开启，否则继续 private COW。

并行推进前先补齐两个计数：metadata/authorization RPC per syscall，以及 owner handoff/revoke 次数。
随后依次验证：IOR easy 的 per-open accumulation、IOR hard 的 disjoint interval、MDTest small-object
packing。不能在同一轮同时改变 ownership、durability 和 directory layout。
