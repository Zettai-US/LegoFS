# 从 POSIX、3FS 与 IO500 接口推导 CXL-NAND LegoFS 设计

状态：I14 后滚动设计与测量稿
日期：2026-08-15

## 1. 文档目标与结论

本文不从现有 lifecycle RPC 名字出发修补协议，而是从应用实际执行的
`lookup/open/create/read/write/fsync/rename/unlink/truncate/readdir/mmap` 语义反推：

1. 哪个对象需要 coherence；
2. 哪个事件是运行时 linearization point；
3. 哪个事件是 crash 后仍成立的 durability point；
4. 哪些状态由 CXL BI 接管，哪些必须由文件系统保留；
5. IO500 的哪一个 phase 会检验该结论；
6. 热路径允许付出多少 RPC、数据遍历、barrier、mapping 和 snoop。

本地审计后的核心结论是：

> cache line 只应是硬件 coherence unit；文件系统 coherence unit 是 directory shard、
> inode、logical range/extent 和 mapping lifetime；crash-consistency unit 是一次文件系统操作；
> durability unit 是 `fsync/fdatasync/sync` 捕获的事务序列边界。

目标架构可概括为：

```text
semantic shard/range ownership
        +
small coherent publication descriptors
        +
immutable COW data for ordinary read/write
        +
stable-address pinned extents for future MAP_SHARED
        +
visible/durable sequence separation
        +
per-shard redo/delta logs and group commit
        +
one host DAX data plane + device-side fill/coalescing
```

当前 lifecycle payload checksum 不是上述任何一种语义的必要组成部分。默认生产路径的
目标应是 **0 次文件系统 payload checksum 遍历**。IO500 的 `-R/-X` 数据校验、恢复记录
的 framing 校验、以及可选的介质端到端 integrity profile 是三个不同问题，不能因为名字都叫
checksum 就混在同一条热路径上。

真实 IO500 接口基线、建议与既有 COW 的逐项裁决及 I10--I14 前后对比见
[`io500-design-assessment.md`](io500-design-assessment.md)。下文保留目标推导；其中“当前路径”的
逐行审计记录了当时实现，已经被 I09--I14 关闭的历史缺口以滚动评估和对应 iteration 文档为准。
I13 的 small Blob 是已完成的历史实验；I14 已将所有 production payload 统一为 DAX arena/read mapping，
只让 TCP 承担控制信息。当前开放问题是 medium interval 串行化、range-aware multi-server placement 和
per-object physical descriptor 压力。

## 2. 证据范围：已确认事实与待验证假设

### 2.1 本地源码范围

本轮直接检查了以下本地工作树，而不是只依据论文摘要：

| 对象 | 本地位置 | 用途 |
|---|---|---|
| LegoFS | 当前仓库 | POSIX interception、lifecycle、WAL、测试和现有 benchmark |
| 3FS | `../3fs` | native Iov/Ior 接口、metadata/data-path 分离、动态 file length、checksum 用途 |
| IO500 ISC26 | `../io500-isc26` | IOR/mdtest/find phase 的实际参数和验证方式 |
| BI platform | `platform/CXLMemSim-riscv` | 两 QEMU runner、MESI/BI、`ssd-stream` 的实际配置和计数器 |

本文中的“当前实现”均可在这些本地源码中定位。文献提出但本地平台尚不能证明的硬件
延迟、PLP 或真实 NAND 性质，统一标为假设，不能写成实验结论。

### 2.2 本轮已经执行的本地检查

| 检查 | 结果 | 能证明什么 | 不能证明什么 |
|---|---:|---|---|
| `legofs-common` library tests | 154/154 | 当前状态机和基础类型测试通过 | 系统级并发与硬件 BI |
| lifecycle multiclient tests | 3/3 | 七类 history 的检查器路径通过 | 两个 OS/QEMU client |
| release multiclient generator | 7 cases accepted | 两个独立 RPC session/owner 可产生并发 history | 2C1S 扩展性与性能 |
| direct-read generator | accepted | acquire/validate/map/read/unmap/release 路径可执行 | 稳态零 RPC 读取 |
| host FNV-1a 扫描 | 1 MiB 约 2.359 ms | 当前算法在本机的 CPU 遍历量级 | QEMU 或真实 CXL 性能 |
| `strace` multiclient | 406 `fsync`、122 `rename` | proof state/trace 是同步写热路径 | 正式 IO500 吞吐 |
| BI Python tests | 55/55 | platform 单元测试在当前主机工具链下全部通过 | guest ELF/完整 E2E |
| 当前父仓库完整 BI build | passed | QEMU、CXLMemSim、OpenSBI、U-Boot、Linux、RISC-V LegoFS 均由当前 dirty 工作树构建成功 | 真实硬件性能与掉电持久性 |
| Type-3 1C1S E2E，64 KiB | passed | 两台 QEMU、devdax、direct write/read、1024 条精确 dirty BI 关联与清理门禁通过 | 2C1S 扩展性、crash recovery、真实介质 durability |
| Type-3 2C1S E2E，64 KiB | rejected at disjoint-write | 三个唯一 host ID、共享 region identity、带外 barrier 与 fail-fast 生效；相邻 32 KiB writes 暴露 1 MiB false conflict 和 64 次忙重试 | 后续 same-range/handoff/shared-read/crash case 尚未执行完成 |

通用构建依赖和 RISC-V GNU cross tools 由 `apt` 安装；Rust target 由 rustup 管理；因发行版
版本不足而单独准备的 Meson/pycotap 位于本仓库 `.cxl-bi-tools/uv`。完整系统结果位于
`.cxl-bi-runs/prep-current/type3/runs/20260814T140314.139642Z-429535/result.json`。该轮两台
QEMU 重叠 38.861 s；1024 个唯一 64 B line 均得到 node1 的 dirty `MODEL` ACK 和 dirty
completion，并满足 `unmap < snoop < ACK < completion < store success`；timeout、protocol
error、delivery/server-copy failure、active binding 和残留 owned process 均为 0。

准备过程还捕获并修正了两个应在 build 阶段失败的问题：缺 `libpmem-dev` 时 QEMU 没有
`pmem=on` 属性，缺 `libslirp-dev` 时没有 node0 端口转发所需的 user network backend。两者现由
apt 提供，QEMU configure 显式 `--enable-libpmem --enable-slirp`。这说明单元测试不能替代完整
E2E，也说明依赖检查必须验证实际能力，不能只验证二进制能否生成。

### 2.3 三类结论必须分开

- **已证明：** 当前源码路径、调用次数、锁、同步文件操作、IO500 参数和现有模型配置。
- **设计推导：** 在已证明的 BI fence、immutable publication 和 epoch reclaim 条件下，可以删除
  哪些 lifecycle 状态和 checksum。
- **待实验：** DAX miss 的 device fill/readahead 策略、SSD DRAM 命中收益、PLP 后的 `fsync` 延迟、真实
  CXL/NAND 的绝对性能。

## 3. 对候选架构观点逐项裁决

| 观点 | 裁决 | 必要修正或条件 |
|---|---|---|
| cache line 只作为硬件 coherence unit | 接受 | 文件系统不得再建立 cache-line lock/version 协议 |
| directory/inode/range/AG 单写 owner | 接受 | owner 最好是 shard queue/epoch，不必是每次 I/O 申请的同步 host lease |
| directory 按 name hash 分 shard | 接受 | 必须同时解决跨 shard rename、readdir snapshot 和热点 skew |
| 小型 coherent control plane | 接受 | read-mostly publication word 与频繁变化的 owner/queue 字段要分 cache line，避免 false sharing |
| 所有普通数据都用 immutable COW | 有条件接受 | 普通 POSIX I/O 适用；已被 MAP_SHARED 的稳定 DPA 不能简单换物理 extent |
| host DAX + device-side fill/coalescing | 接受接口收敛，device policy 待测 | 不再加入 TCP/Blob payload path；当前 BI 未校准 NAND/DRAM 两级延迟 |
| persist before publish | 修改 | durable-success 必须如此；普通 `write()` 应允许先 coherent-visible，再由 `fsync` 推进 durable 序列 |
| per-shard redo log | 接受 | 跨 shard 操作必须引用同一个 commit descriptor，不能只靠固定加锁顺序 |
| `fsync` 只到 PLP-protected DRAM | 条件接受 | 设备必须真实声明该 persistence domain；当前 file-backed 模型不构成 PLP 证据 |
| mmap 首次写 fault 获取 range owner | 接受 | 需要内核 DAX/FUSE-DAX/VFS 集成；当前 LD_PRELOAD 不能管理 PTE 和裸 store |
| mapped extent 不做 FS 级地址搬移 | 接受 | DPA 稳定到全部 mapping epoch 退出；NAND 物理移动交给 FTL |
| metadata/control 长期驻留 device DRAM | 接受 | control 必须 pinned；其容量和冲突行为要独立计量 |
| allocator 按 allocation group 分权 | 接受 | inode ID、data extent 和 log space 都要批量领取，避免 global bitmap/fetch-add |
| lifecycle payload checksum 证明 coherence | 拒绝 | generation、grant、BI fence、publication ordering 和 lifetime 才是证明对象 |

## 4. 当前系统的真实接口与结构性问题

### 4.1 它目前不是应用可见的 DAX mmap 文件系统

当前 `mmap` 只发生在 client 内部：一次 `read()` 或 `write()` 获取 grant 后，client 打开本地
device、`fstat`、`mmap` exact range、复制数据、`munmap`，再继续 RPC。应用自己的
`mmap(..., MAP_SHARED, ...)` 和 `msync()` 没有被 LegoFS syscall dispatcher 实现。

因此目前能够声称的是“POSIX read/write 的内部 direct mapping”，不能声称：

- 应用 load/store 直接访问文件；
- 多 host PTE coherence；
- `page_mkwrite` ownership；
- truncate/unlink 对远端 DAX PTE 的 shootdown；
- `msync` 的文件事务语义。

IO500 的 POSIX IOR/mdtest 不依赖 application mmap，所以第一阶段可先把 read/write 路径做好；
真正的 MAP_SHARED 是独立内核接口里程碑，不能用 LD_PRELOAD 的内部 mmap 伪装完成。

### 4.2 当前 write 是 proof pipeline，不是生产 data path

一个 lifecycle range write 当前依次执行：

```text
range_generation
  -> reserve
  -> prepare
  -> direct_grant
  -> client mmap + store + checksum + unmap
  -> store_direct
  -> persist
  -> commit
  -> publish
  -> visible-size update
```

其中至少八次串行控制往返；普通 `write()` 在返回前已完成 data persist、commit 和 publish。
这使 `fsync()` 在 lifecycle fd 上只更新 size 后查询一次 `lifecycle_file_info`，没有推进新的
durability boundary。`fsync` 与 `fdatasync` 还共用完全相同的 dispatcher 路径。

这既浪费普通 write 性能，也导致 benchmark 无法区分 durability 成本：IOR `-e` 本应测量阶段末尾的
boundary，现在绝大多数成本已被摊到每个 write。I09 已拦截 MDTest `-Y` 调用的 `sync`，但当前
durable-write profile 下它只能 audit 已逐操作持久化的状态；V/D 与 group commit 仍未实现。

### 4.3 namespace 与 layout 不是同一个原子事务

当前 metadata WAL 会在内存 metadata mutation 前 append + fsync；随后 lifecycle/data layout
再被应用。namespace mutation 使用全局 `namespace_layout` mutex，但 `read_metadata` 不使用该
mutex，所以另一请求可能先观察到新名字，再遇到尚未完成的 lifecycle/layout 副作用。

另外：

- client rename 只允许 source/destination 由同一 distributor host 负责，否则返回 `EXDEV`；
- server 成功 rename 后，client 再串行通知其他 server 更新 layout；
- client txnlog 是失败重试记录，不是跨 server 原子 commit；
- unlink 先删除 metadata，再删除其他 server 上的数据；
- server 明确把 open-but-unlinked 的完整 POSIX lifetime 放在当前范围之外，并可能 eager delete；
- directory open 会向全部 server fan-out，再在 client 合并 dirent。

这些问题不能靠更快的 CXL cache line 解决。

### 4.4 syscall 进入 intercept 后仍需证明最终处置

intercept hook 看见 syscall 不等于 LegoFS 已经处理它：dispatcher 未实现的调用仍会返回
`ForwardToKernel`。对 LegoFS base path/fd 而言，这可能让 benchmark 静默落到 host filesystem；
application-created thread 也可能进入 hook、但没有 thread-local LegoFS client。`sync`、application
`mmap/msync` 是直接风险。

当前工作树已在 LegoFS client dispatcher 外层加入最终处置闭包：先判断 path/fd/global durability
ownership，再把结果唯一分类为 handled、rejected、non-LegoFS forward 或 forbidden LegoFS forward；
最后一种在返回内核前变成 `ENOTSUP`。I09 已让 `sync/syncfs` 在 durable-write profile 中执行全
server authoritative audit，真实 IO500 复测的 forbidden forward 为零；它不是未来 V/D 模型的
captured-target/group-commit。这个检查不是第二套 syscall interception，而是 intercept 后的防逃逸 gate。

正式性能结果必须先有：

```text
handled_legofs_syscalls[type]
rejected_legofs_syscalls[type]
forwarded_non_legofs_syscalls[type]
forbidden_legofs_forward[type]
```

只要 `forbidden_legofs_forward != 0`，该 run 就无效，而不是“兼容 fallback”。

### 4.5 当前同步 proof I/O 会淹没被测协议

`LifecycleStore` 用一个 mutex 保护整个 durable state。每次状态改变都序列化全部 state，并执行：

```text
write temporary file -> fsync(temp) -> rename -> fsync(parent)
```

每条 trace event 又执行 JSON write、flush、fsync。本地七 case multiclient generator 只有 16 次
direct store 和 7 次 read，却观察到：

| 系统调用 | 次数 |
|---|---:|
| lifecycle state replacement `rename` | 122 |
| total `fsync` | 406 |
| lifecycle trace event | 162 |

`406 = 122 * 2 + 162`，恰好对应每次 state replacement 的两个 fsync 与每个 trace event 的一个
fsync。这个机制很适合早期 crash-proof，但不能进入 performance profile。

### 4.6 现有 host multiclient 的准确边界

`legofs-lifecycle-multiclient` 是一个 current-thread Tokio 进程。它在本进程内启动一个 server task，
建立两个 `HistoryClient` RPC connection，owner 分别为 10001 和 20002，并用 `tokio::join!`
制造并发。它证明的是“两逻辑 client session 的状态机 history”，不是：

- 两个进程的 page table/cache；
- 两个 QEMU host ID；
- 两个 client guest 与一个 server guest；
- 2C1S throughput scaling。

该工具应继续作为毫秒/秒级本地 gate，但正式 2C1S 必须是三个独立 endpoint。

## 5. 为什么当前 payload checksum 是无用功

### 5.1 当前实际做了多少遍

`fabric_checksum` 是标量 64-bit FNV-1a。对一次成功的 direct write：

1. client 对完整 canonical range 计算一次；partial write 先把完整 1 MiB 读回；
2. server `store_direct` 再读完整 candidate 并计算一次；
3. server `commit` 再读并计算一次；
4. server `publish` 再读并计算一次。

所以每个被触及的 1 MiB range 至少扫描 4 MiB。Blob read 是 server 一次、client 一次；direct read
也会在 client 把完整 1 MiB 扫描一次。

本机 i7-8565U、release 等价的 FNV loop、五次运行得到：

| 扫描大小 | 平均时间 | 吞吐量级 |
|---|---:|---:|
| 64 KiB | 约 147 us | 约 0.41 GiB/s |
| 1 MiB | 约 2.359 ms | 约 0.41 GiB/s |

仅四次 1 MiB checksum 就约 9.44 ms，还没有计算 RPC、mapping、persist、state fsync 和 BI。
按 IO500 的 useful bytes 计算，名义放大为：

| 请求 | checksum bytes / useful bytes |
|---|---:|
| MDTest hard 3901 B | 约 1075x |
| random 4 KiB | 1024x |
| IOR hard 47,008 B，不跨 range | 约 89x |
| IOR hard 47,008 B，考虑平均跨界 | 约 93x |
| aligned 1 MiB | 4x |

固定 1 MiB COW 本身还有 copy、mapping 和 persist 放大；上表只计算 checksum。

### 5.2 它没有证明什么

payload 相等不能证明：

- writer 是合法 owner；
- stale mapping 已被撤销；
- dirty cache line 已完成 BI writeback；
- commit 发生在 publish 之前；
- 旧 extent 没有被 reader/PTE 引用；
- 多对象 rename/create 的 crash atomicity；
- 数据已经进入声明的 persistence domain；
- publish 后数据不会再被非法修改。

而且 `publish` 最后一次 hash 后仍然存在 TOCTOU：hash 相等只说明那一刻读到的 bytes 相等，
并没有让之后的写变得不可能。

### 5.3 它现在唯一真正覆盖的故障

现有 checksum negative tests 会在 lifecycle 阶段之间直接修改 candidate。它们证明 FNV 能发现
“trusted unmap 后 candidate 仍被改写”，但生产系统的正确解法应是：

```text
grant identity + owner epoch
        -> writer unmap/release
        -> BI range fence and dirty completion
        -> revoke stale writer capability
        -> immutable descriptor publication
```

若 stale writer 仍可写，checksum 只是偶然报警器，系统授权与 fence 已经失败；若上述链真正成立，
在 store/commit/publish 各扫一遍就没有新增证明力。

### 5.4 四类校验必须分开

| 类别 | 是否保留 | 位置 |
|---|---|---|
| lifecycle payload checksum，作为 coherence 状态条件 | 默认删除 | production read/write 热路径为 0 次 |
| IO500 IOR `-R`、mdtest `-X` | 必须保留 | 应用端独立 correctness oracle |
| WAL/commit frame CRC | 按恢复格式保留 | 只检测 torn/corrupt recovery record，不扫描文件 payload |
| 介质/链路端到端 integrity | 独立可选 profile | 一次融合 CRC/ECC，cold fill、replication、recovery 或 scrub 时验证 |

3FS 的 CRC32C 是可配置的数据传输/副本/介质完整性机制。其 client 在 write request 形成时计算，
read 时可校验 server 返回值，chunk engine 还会 reuse/combine CRC。它不是多 host coherent memory 的
generation、ownership 或 publish 协议，因此不能作为 LegoFS 重复 FNV 的依据。

### 5.5 删除后的正确性替代物

默认 production profile 删除 payload checksum 后，必须由以下不变量直接承担责任：

1. grant 精确绑定 `(owner_epoch, op_id, file_id, logical_range, physical_extent, generation)`；
2. writer 只能写 unpublished private extent；
3. publish 前完成 writer release 与该 range 的 BI dirty completion；
4. 一个原子 publication word 以 release ordering 发布 immutable generation；
5. reader 以 acquire load 选择 generation，旧 extent 在 reader epoch 结束前不复用；
6. generation 与 owner epoch 阻止 lost reply、stale client 和 ABA；
7. durability 由 data persist、redo record 和 commit point 的顺序证明；
8. benchmark 仍用外部已知数据模式验证端到端结果。

删除 checksum 不是“关闭检查换性能”，而是删除没有对应语义的重复数据扫描，改为验证真正的
授权、ordering、lifetime 和 crash invariants。

## 6. 3FS 对当前设计真正有用的接口经验

### 6.1 应直接吸收的部分

本地 `3fs/docs/design_notes.md` 和 `hf3fs_usrbio.h` 显示：

- POSIX/FUSE 负责 open/close/stat 等 metadata 操作；fd 再注册给 native path；
- `Iov` 是应用与 native client 共享的大 buffer，可注册为零复制数据区；
- `Ior` 是类似 io_uring 的小共享 ring，read/write ring 分开；
- `io_depth` 控制每批处理量，多个 batch 可并行；
- 多线程推荐各自使用 ring，避免共享 ring 的同步竞争；
- open 后缓存 file layout，数据路径自行计算 chunk ID 和 chain，不让 metadata service 进入每个 I/O；
- fixed chunk、batch 和 immutable committed version 让读路径简单。

对应到 CXL LegoFS：

```text
POSIX compatibility path: open/stat/create/rename
                         -> cached semantic descriptors

native performance path: per-thread SQ/CQ + registered CXL/Iov arena
                         -> batched range commands
                         -> one completion per batch
```

数据已经在 coherent CXL region 中时，不需要照搬 RDMA data transfer，但必须吸收“注册一次、layout
缓存、异步 batch、per-thread ring、metadata 不进稳态 data path”这组接口原则。

### 6.2 不能照搬的部分

- 3FS 的 CRAQ 解决网络节点/SSD failure domain，不替代单 CXL coherence domain 的 BI 与 extent lifetime。
- 3FS metadata 依赖 FoundationDB SSI；本设计必须自己给 directory/inode transaction 定义 commit point。
- 3FS 活跃写文件的 length 默认可以约 5 秒 eventual，close/fsync 才查询精确长度。若 LegoFS 声明
  强 POSIX stat，就不能默默继承该语义。
- 3FS checksum 对应网络和 replica integrity；本设计的 coherent resident fast path 不应照搬每读必算。
- 3FS FUSE 单共享 queue 的约 400K 4 KiB read/s 瓶颈提醒我们避免单 global ring/mutex，而不是说明
  任意 user-space path 都足够快。

### 6.3 file size 的可扩展设计

IOR hard 让多个 rank 写同一个 file 的不同 offset。如果每次写都原子更新一条 inode-size cache line，
该行会在 host 间 bounce。建议每 inode 使用：

```text
truncate_epoch
base_size
per-host/per-shard high_watermark[epoch]
```

writer 只更新自己拥有并独占 cache line 的 high watermark；`stat` 对少量 host slot 取 max，后台或
`fsync` 合并。truncate 递增 epoch，旧 epoch writer 的 publication 必须失败并重试。若 workload 已知
最终大小，可预分配并直接冻结 size。这样可以保留强 runtime size，又不制造 global max cache-line
热点。

## 7. IO500 实际 phase 对设计的要求

### 7.1 IOR phase

本地 ISC26 phase source 实际生成以下关键参数：

| phase | 实际接口形态 | coherence/persistency 压力 |
|---|---|---|
| IOR easy write | 默认 2 MiB transfer、`-F` file-per-process、`-g -e`、stonewall/wearout | 独立 writer 吞吐；每个 write 的控制与 COW 放大；末尾 fsync |
| IOR easy read | `-C -Q 1 -R` | rank reorder 后读取其他 rank 写的数据，直接检验 publish/跨 client visibility；`-R` 检验内容 |
| IOR hard write | 单 shared file、47,008 B transfer/block、很多 segment、`-e` | disjoint-offset 多 writer、shared inode size、range 边界、false sharing |
| IOR hard read | 同一 shared file、`-R` | immutable shared read、layout cache、跨 client generation visibility |
| random 4 KiB | shared file、`-z` fixed seed、`-e` | 小随机写 COW/delta policy、热点 range、SSD cache residency |
| random 1 MiB | shared file、1 MiB random transfer、`-e` | 大 extent path、random residency 与 async miss handling |

`-e` 是 write phase 末尾的 `fsync`。正确的普通 write 路径应先积累 visible-but-not-yet-durable
generation，再让 `-e` 测到一次真实的批量 durability boundary。当前“每 write 已 persist，fsync 只
query”会扭曲这个评测。

Stonewall 和 wearout 共同决定有效工作量。几秒级 smoke 可以用于功能调试，但不得包装成正式
IO500 score；性能轮要保存 rank CSV、实际 operation count、stonewall status 和 wearout 工作量。

### 7.2 MDTest 与 find phase

| phase | 实际接口形态 | 主要设计压力 |
|---|---|---|
| mdtest easy create | 每 rank unique dir：`-u -L -F -C -Y -W` | 无关 directory/AG 应线性并行；`-Y` 的 sync 在计时内 |
| mdtest easy stat | `-T` | local dentry/inode cache；steady state 不应逐次 RPC |
| mdtest easy delete | `-r` | unlink transaction、异步 retire/reclaim |
| mdtest hard create | shared tree、timed subdir `-t`、每 file 写 3901 B、`-C -Y -W` | dir shard hotspot、inode/AG allocation、小写放大、global sync |
| mdtest hard stat | `-T` | shared directory metadata read scaling |
| mdtest hard read | `-E -X`，每 file 3901 B | 小文件 read；`-X` 是必须保留的应用 correctness oracle |
| mdtest hard delete | `-r` | dir shard update、open/link lifetime、reclaim backlog |
| find easy/hard | 遍历 mdtest tree，按 name/size/newer 过滤 | readdir snapshot、stat cache、目录只读 fan-out |

MDTest 的 `-Y` 会调用 `sync`。I09 首轮真实运行捕获到 host forward，随后已补齐 LegoFS
`sync/syncfs` 并在复测中证明 forbidden forward 为零。当前 profile 是 `V == D` 的 durable-write，
所以 sync audit 足以保持既有语义；它不替代后续 V/D profile 的 captured-target durable barrier。

### 7.3 IO500 运行前的 syscall coverage gate

每个 phase 必须先运行 syscall census，再允许计分：

| syscall 类别 | 目标行为 |
|---|---|
| LegoFS base path lookup/open/stat/create/unlink/rename | handled 或明确 `ENOTSUP`，禁止 host forward |
| LegoFS fd read/write/pread/pwrite/readv/writev/lseek/fsync/fdatasync/close | handled，禁止 host forward |
| `sync`/`syncfs` | 推进 LegoFS 全局/文件系统 durable barrier |
| application `mmap/msync` | 初始 IO500 profile 若未使用可为 0；一旦出现必须 fail closed，不能伪装 host mmap |
| 非 LegoFS 路径、MPI/runtime fd | 允许 host forward，并单独计数 |

还必须验证每个真正执行 I/O 的 application thread 已启用 interception。仅进程 constructor 成功并不
证明 MPI/worker thread 的 syscall 进入 LegoFS。

## 8. Coherence 状态机

### 8.1 状态对象

该状态机描述 filesystem range/extent lifetime，不重复 MESI：

```text
FREE(g)
  -> PRIVATE_WRITE(owner_epoch, op_id, logical_range, physical_extent, g+1)
  -> SEALED_COHERENT(g+1)
  -> PUBLISHED_SHARED(version=g+1, retire_epoch=none)
  -> RETIRED(retire_epoch=r)
  -> REVOKING(r)
  -> RECLAIMABLE(g+1)
  -> FREE(g+1)
```

关键约束：

- `PRIVATE_WRITE` 只有一个 owner；其他 writer 必须在同 range shard 排序。
- writer 只能修改 private extent；已 published 的 ordinary-I/O extent 是 immutable。
- `PRIVATE_WRITE -> SEALED_COHERENT` 的证据是 unmap/release、BI snoop、dirty ACK/completion 与 writer
  capability revoke，不是 payload checksum。
- publication 是一个小 descriptor 的 release store；reader acquire load 后才能读取 payload。
- COW publication 不需要先 revoke old readers。已开始的 read 可线性化在 publish 之前并完成旧
  extent；publish 后开始的 read 由 descriptor version 选择新 extent。
- old extent 只在所有 reader/mapping epoch 越过 `retire_epoch` 后进入 REVOKING。
- physical reuse 前做一次 range fence/revoke，并递增 generation，防止 stale cache/PTE 与 ABA。

由此得到一个重要简化：

> 普通 COW write 的 publish 不应触发对旧只读 generation 的 data invalidation；BI dirty handoff 只
> 发生在封存新 candidate、真实 writer ownership 切换、或旧 physical range 复用前。

### 8.2 publication descriptor

每个 read-mostly object 用一个独立 cache-line 对齐的 publication word：

```text
DirShardPublication  = {root_slot_or_ptr, version}
InodePublication     = {attr_root, extent_root, version}
RangePublication     = {physical_extent, generation, flags}
```

实现上优先把 root selector 与 generation 打包成单个原子 word；若无法单 word 表达，则用 sequence
lock 并保留 immutable slots。reader 不能分别读取一个会撕裂的 pointer 和 version。

owner epoch、submission queue head/tail、统计计数与 publication word 分 cache line。否则 writer 更新
queue 会把所有只读 client 的 version line 一起 invalidated。

### 8.3 本地 metadata cache

```text
lookup(name):
  enter local read epoch
  acquire-load directory-shard publication word
  if local entry.tag == publication.version:
      return local DRAM dentry
  else:
      read immutable shard root, refill local cache, return
  leave epoch
```

publication word 通常已在本 CPU cache，因此 steady-state 没有 RPC。owner 更新 publication 时，硬件
BI 使远端旧 word 失效；下一次 lookup 自然看见新 version。软件不需要给每次 lookup 发 lease RPC。

### 8.4 directory shard 与跨 shard transaction

ownership key 使用 `(directory_inode, name_hash_range)`，而不是 whole directory。单 name create、
lookup、unlink 通常只进入一个 shard。

跨 shard rename 不能只“按 shard ID 加两把锁”。固定顺序只防 deadlock，不给 lockless reader 一个
单一可见点。目标协议是：

```text
prepare REMOVE delta in source shard
prepare ADD delta in destination shard
prepare inode/parent delta if needed
all deltas reference TxnDescriptor(txid)
release-store TxnDescriptor.visible_commit = 1  <-- runtime linearization
publish/advance participant shard versions
```

reader 若遇到带 txid 的 root/delta，依据同一个 commit word 解释 old 或 new。持久化时同理只允许一个
durable commit point。旧 roots 由 epoch 保留，所以 reader 不会看到“两个名字都没有”的中间态。

### 8.5 shared file 的 disjoint write

logical range ownership 必须与 inode metadata 分离：

```text
file F:
  range 0        -> shard 0 queue
  range 1        -> shard 1 queue
  range 2        -> shard 2 queue
  size           -> per-host high watermark + truncate epoch
```

IOR hard 的两个 client 写不同 offset 时，data owner、extent allocation 和 queue 均应独立。只有两个
write 真正覆盖同一 logical range，或同时与 truncate 冲突时，才在一个 owner 处形成全序。

首轮 2C1S 已给出反例：`[0, 32 KiB)` 与 `[32 KiB, 64 KiB)` 被固定 1 MiB canonical range 合并，
输家在赢家的 2 MiB mapping/full-range checksum 尚未结束时完成 64 次 reserve/reject RPC，随后从
blocking `write()` 返回 `EAGAIN`。因此“range”必须分成两个概念：

```text
semantic conflict interval  = 实际 page/delta/write interval，用于 owner queue 与并发判断
backing/layout extent       = 较大 immutable/COW/FTL 单位，用于布局、合并和顺序写效率
```

二者可以由同一个 shard owner 批量合并，但不能因为共享 backing extent 就制造应用级 false conflict。
真正重叠的 writer 也不应靠 client 反复申请新 op-id；它提交一次稳定 command，在 owner queue 得到
唯一顺序和 completion。只有显式 nonblocking API 才允许返回 `EAGAIN`。

## 9. Persistency 状态机

### 9.1 visible 与 durable 必须分离

对每个 file/shard 维护：

- `V`：当前 runtime visible sequence；
- `D`：已经 durable、crash 后保证恢复的 visible prefix，始终 `D <= V`；
- unpublished candidate 自己的 data/log persist 状态，不计入 `V` 或 `D`。

普通 POSIX write：

```text
prepare private candidate g=V+1
  -> seal coherent
  -> publish descriptor
  -> V = g
  -> return visible success
  -> background persist data + redo records
  -> durable commit advances D over contiguous committed prefix
```

`fsync(fd)`：

```text
capture target T = current V
  -> persist every dirty data generation <= T
  -> persist required inode/extent/size redo records
  -> persist one commit/checkpoint record for T
  -> D >= T
  -> return
```

crash recovery 只重建 durable commit 所覆盖的 generation，并令恢复后的 `V = D`。未 fsync 的
`D < generation <= V` 可以丢失，但不能恢复出半个 extent map、悬空 dirent 或伪造 durable success。

### 9.2 durable-write profile

`O_SYNC/O_DSYNC` 或明确声明 durable-success 的操作使用：

```text
prepare -> seal coherent
        -> persist data and redo records
        -> durable commit
        -> publish descriptor
        -> V = D = g
        -> return
```

这里才严格适用 `persist before publish`。普通 write 若也强制该顺序，会错误地把 NAND/flush barrier
变成每个小写的同步延迟。

### 9.3 namespace transaction

create/unlink/rename 的 runtime transaction 状态为：

```text
FREE
 -> PREPARED(participant deltas)
 -> VISIBLE_COMMITTED       # single runtime commit word
 -> DURABLE_COMMITTED       # log records + durable commit
 -> CHECKPOINTED/RECLAIMED
```

durable profile 可以交换中间两步：先 DURABLE_COMMITTED，再 VISIBLE_COMMITTED。无论哪种 profile，
同一事务内的 dirent、inode、link count、allocator delta 只能由一个 commit point共同决定。

### 9.4 group commit 与 persistence domain

per-shard log 的每条 data/metadata delta 可先 append 到 device DRAM，再由一次 barrier 提交一组 sequence。
如果未来设备明确保证 PLP-protected DRAM 是 persistence domain，`fsync` 可在 commit 到该 domain 后返回；
否则必须继续等 backing NAND/file durable。当前 `ssd-stream` 的 host `fsync` 只能作为功能模型中的
persistence provider，不能替真实 PLP 背书。

## 10. 从每个文件系统操作推导目标协议

### 10.1 `lookup/stat/open`

**当前路径：** pathname metadata 每次 RPC；`stat/fstat` 远端 read_metadata；directory open fan-out
全部 server；open-create 在 create 后再次 read_metadata；可选 open tracking 广播所有 server。

**目标对象：** directory shard publication、inode publication、immutable layout root。

**目标路径：** local cache + acquire-load coherent version；miss 才读 CXL metadata。read-only open 缓存
layout，不注册全局 fd session。只有 writer、unlink lifetime 或 mmap 需要 session/epoch slot。

**linearization：** reader 对单一 publication word 的 acquire load。更新并发发生时，reader可在线性化
点之前返回旧 immutable object，或之后返回新 object，不能拼接。

**性能预算：** cache hit 为 0 RPC、0 invalidating snoop、一次本地 descriptor load；directory open
只扫描本次 snapshot 的 shard roots，不向 server RPC fan-out。

**验证：** MDTest easy/hard stat、find；C0 rename/create 后 C1 lookup；publication BI invalidation 后不
允许 stale local cache 命中。

### 10.2 `create/mkdir`

**当前风险：** metadata name 可先可见，lifecycle/layout 初始化仍未完成；每次 inode/extent 分配可能
进入共享状态；MDTest hard 还附带 3901 B write 与 timed sync。

**目标对象：** parent dir shard、inode ID range、inode record、必要的 allocation group。

**目标路径：** client/owner 从预领 inode range 分配；构造 immutable inode 与 dir delta；单 shard
enqueue 一次；发布一个 transaction commit word。mkdir 的新 directory shard roots 可预先初始化。

**linearization：** transaction visible commit。commit 前 lookup 必须得到 ENOENT；commit 后 inode 与
dirent 必须同时可读。

**durability：** ordinary create 可先 visible；`fsync(parent)` 或 `sync` 推进 durable commit。durable
create profile 先写 redo/commit 再 visible。

**性能预算：** one SQE/one CQE、无 global inode fetch-add、无 per-op fsync、payload checksum 0。

**验证：** crash cut 覆盖 inode alloc、dir delta、commit 前后；MDTest easy 检验独立 shard scaling，
hard 检验 shared directory sharding。

### 10.3 `read/pread/readv`

**当前路径：** 每 1 MiB range 执行 acquire RPC、validate RPC、open/fstat/mmap、读完整 range、FNV、
munmap、release RPC；3901 B 也读和 hash 1 MiB。

**目标对象：** range publication 与 reader epoch。

**目标路径：** acquire-load descriptor；进入本地 QSBR/epoch；从长期只读 mapping 复制 useful bytes；
退出 epoch。批量 read 在一个 epoch 中处理多个 extent。native Iov path 可直接把 completion 交给应用。

**linearization：** descriptor acquire load。old extent immutable 并受 epoch 保护，因此 copy 期间发生
publish 也安全。

**性能预算：** steady state 0 RPC、0 mmap/munmap、0 payload checksum、0 invalidating snoop；POSIX
一次 useful-byte copy，native path 可零 copy。

**验证：** IOR `-C -Q 1 -R`、mdtest `-E -X`、shared-read BI counter、publication 前后并发 history。

### 10.4 `write/pwrite/writev`

**当前路径：** 1 MiB COW、至少八次串行控制往返、四次 full-range FNV、逐 write persistence 与
visible-size update。

**目标对象：** logical range owner、private extent、range descriptor、size epoch/high-watermark。

**目标路径：** 从 per-owner AG 取 private space；按 workload 选择 64 KiB page/delta 或大 extent；写
payload 一遍；做 writer release + BI fence；向 range owner 提交一个 batched publish command。多个
range 的 syscall 可用同一 SQ batch。

**linearization：** range descriptor release publication；同 range command 由一个 shard queue 排序。
不同 range 无需共享锁。

**durability：** 普通 write 更新 V 后返回，data/log 异步持久；`O_SYNC` 等待 D。失败前可按 POSIX
partial-write 返回已经 publication 的字节范围。

**性能预算：** payload 一次写；default payload checksum 0；每 batch 一次 submission/completion；
普通 write 0 persistence barrier；无 global mutex。

**验证：** IOR easy、hard、random；2C1S disjoint/same-range；useful/write/persist/backing bytes 和
queue wait 分开统计。

### 10.5 `fsync/fdatasync/sync/syncfs`

**当前路径：** lifecycle fsync 更新 size 后 query file_info；普通 write 已逐次 persist；`sync/syncfs`
已进入 LegoFS 并 audit 所有 authoritative lifecycle store 的 pending operation，但不产生新的 group commit。

**目标路径：** `fsync` capture file target V；驱动 data、extent、required inode/size records 与 commit
到 persistence domain；group commit 后更新 D。`fdatasync` 可跳过非必要 timestamps，但不能跳过
恢复 file data 所需的 size/extent。`sync` capture 全部 dirty shard 的 target vector；`syncfs` 只处理
对应 LegoFS instance。

**linearization/durability：** syscall return 前 `D >= captured target`。并发新 write 可以落在 target
之后，由下一次 barrier 负责。

**性能预算：** 每 dirty domain/batch 一次有序 commit，不是每历史 write 一次 barrier；多个 caller
合并为 group commit。

**验证：** IOR `-e`、MDTest `-Y`；每个 crash cut 后检查 ACKed target；persist error 必须传回应用。

### 10.6 `rename/link`

**当前路径：** distributor host 不同即 `EXDEV`；一个 server rename 后串行更新其他 layout；txnlog
只帮助 retry，不能提供跨 shard atomic visibility。

**目标对象：** source dir shard、destination dir shard、inode/link-count/parent record、单 TxnDescriptor。

**目标路径：** 固定顺序获得 participant owner 或向 transaction coordinator enqueue；构造 immutable
REMOVE/ADD/INODE deltas；用唯一 commit word 发布。directory move 还需对 ancestor epochs 做 cycle
validation。

**linearization：** `TxnDescriptor.visible_commit` 的原子 release store，而不是第一或最后一个 directory
root update。

**durability：** participant redo records 全部 durable 后，只有一个 durable commit。recovery 根据它
全做或全不做。

**性能预算：** one transaction submission；只锁相关 shard；无 filesystem-global transaction mutex；
同 shard rename 是 optimized one-shard case。

**验证：** C0/C1 在 commit 前后反复 lookup source/destination；禁止出现两边都无或不允许的双名状态；
每个 participant crash cut；`RENAME_NOREPLACE/EXCHANGE` 单独测试，未支持 flag fail closed。

### 10.7 `unlink/rmdir/close`

**当前风险：** namespace 先删、data 后删；完整 open-but-unlinked semantics 不在当前范围；eager delete
可能让已打开 fd 失效。

**目标路径：** unlink transaction 删除 dirent并递减 link count；link count 归零只把 inode 标为
LOGICALLY_DEAD。open fd 继续通过 inode identity 访问。最后一个 open/mapping/session 退出后，把 extents
放入 RETIRED；epoch 与 range revoke 完成后才回到 allocator。

**linearization：** namespace commit。之后新 lookup 是 ENOENT，已有 fd 仍合法。

**durability：** dirent/link-count transaction 一个 commit；extent free 是可重放的异步 reclaim，不能
早于 logical death 与 lifetime quiescence。

**性能预算：** unlink latency不等待 NAND erase或全量 data delete；reclaim batch 化。

**验证：** open-unlink-read/write-close、client crash with open session、MDTest delete、free-list recovery。

### 10.8 `truncate/ftruncate`

**目标对象：** inode truncate epoch、size、受影响 range descriptors、mapping lifetime。

**目标路径：** truncate owner 递增 epoch，使旧 epoch writer publication 失败；原子发布新 size 与 extent
map root。shrink 后 tail extent retire，partial tail 必须保证以后 extend 读到零而不是旧数据；extend
产生 hole，不必立即分配物理空间。

**linearization：** inode publication/transaction commit。racing write 或在线性化前完成，或因 epoch
stale 重试到 truncate 之后。

**durability：** size、map delta 与 retire list 同一事务；free 延后，不属于 truncate 的同步完成条件。

**验证：** same-range writer vs truncate、不同 range writer、crash cut、shrink-extend zero-fill、旧 reader
在 epoch 内完成。

### 10.9 `readdir/getdents/find`

directory sharding 后，open-dir 捕获每个 shard 的 immutable root/version vector，并在该 fd 生命周期
内扫描这些 roots。因为 roots 受 epoch 保护，不需要锁住整个 directory。若 profile 要求比 POSIX 更强
的并发 snapshot，可在版本变化时重试；IO500 find 发生在 create+sync 之后，首先优化稳定只读 snapshot。

**性能预算：** 0 RPC fan-out；顺序扫描 shard roots；metadata pinned/cached；不因其他 directory 的
update 失效。

**验证：** find name/size/mtime count 与 MDTest stonewall 文件精确对应；并发 create/delete 的弱/强
readdir 语义必须在 profile 中写明。

### 10.10 application `mmap/msync`

这一项不能直接复用 ordinary immutable-COW read/write 状态机。MAP_SHARED 的 PTE 指向一个物理 DPA；
仅发布新 extent descriptor 不会自动修改所有 host 的旧 PTE。

未来 kernel-integrated 状态机应为：

```text
MAPPABLE_STABLE_DPA
 -> MAPPED_RO(refs, map_epoch)
 -> WRITE_FAULT_CLAIM(owner, range)
 -> MAPPED_DIRTY
 -> FLUSHING(msync/fsync target)
 -> DURABLE
 -> RETIRED
 -> CROSS_HOST_PTE_REVOKE
 -> all map epochs quiescent
 -> RECLAIMABLE
```

规则：

- mapped logical extent 的 CXL-visible DPA 固定，直到所有 PTE/reference 退出；
- NAND physical relocation 留给 FTL，不改变 DPA；
- `page_mkwrite` 或等价 fault path 获取 range write ownership；
- cache-line BI 处理同一 stable DPA 上的 store visibility；
- `msync/fsync` 处理 dirty range 到 persistence domain 的顺序；
- truncate/unlink 必须跨 host revoke PTE 并等待 mapping epoch，不能只发软件 lease release；
- 在该内核路径完成前，strict IO500/profile 对 LegoFS fd 的 mmap/msync 必须 `ENOTSUP`，不能 forward。

## 11. NAND-backed 单一 DAX data plane 的可验证设计

### 11.1 一个 host 接口、三种 device 内部行为

```text
resident immutable data / latency-sensitive read
  -> long-lived read-only DAX mapping

small random write
  -> DAX store into device-DRAM delta/page log
  -> background merge/coalesce into larger NAND unit

cold DAX load or streaming miss
  -> device internally fills cache/page from NAND
  -> firmware readahead and multiple outstanding requests
```

这里不为 small/cold data 再加入 Blob/TCP host path。所有应用 payload 仍通过同一 DAX mapping；设备可以
按 residency、访问尺寸与顺序性选择 DRAM hit、4 KiB fill、readahead 和 NAND coalescing。policy 至少
需要观察：

- device DRAM hit/miss；
- fault/fill latency；
- useful bytes 与 backing read/write bytes；
- CPU stall 与 outstanding depth；
- access sequentiality/reuse；
- extent 是否被 mmap/pinned。

### 11.2 当前 `ssd-stream` 不能直接证明 adaptive DAX 收益

当前 runner 配置是 4 KiB page、16 MiB cache、16-page readahead、`io_uring=false`、
`O_DIRECT=false`，并设置 `CXL_LATENCY_INJECT=0`。它有 page fault/cache hit/eviction/dirty flush 行为，
但没有校准的“device DRAM sub-us vs NAND tens-us”两级延迟。

此外 `SsdStreamingStats.bytes_written` 在 logical write 时加 `size`，dirty page writeback 时又加 page size，
同一 counter 混合了逻辑 traffic 与 backing writeback。开始讨论 write amplification 前应拆成：

```text
logical_read_bytes
logical_write_bytes
backing_read_bytes
backing_write_bytes
dirty_flush_pages
fsync_count / fsync_time
cache_hit / demand_miss / readahead_hit / eviction
```

### 11.3 必需实验

device-side policy 只有在以下同 workload sweep 后才能接受：

1. cache residency 0%、25%、50%、75%、100%；
2. 分离设置 CXL/control、DRAM hit、backing miss 和 persist latency；
3. outstanding depth 1 到饱和；
4. 4 KiB random、47,008 B shared、1/2 MiB sequential/random；
5. DAX demand miss 在不同 device fill/readahead/outstanding-depth 下的 CPU stall、tail latency 和 bandwidth；
6. 相同 logical result、相同 durability profile、相同 checksum policy。

I09 已用真实 IO500 phase 完成当前启用接口的逐 rank/thread census，并让 forbidden forward 为零。
尚需实现 V/D 后 `sync/syncfs` 的 captured durable target；在此之前可以优化工作量与接口，但不能把
file-backed/TCG wall time 写成真实 NAND 结论。

## 12. 目标 control/data/persistence plane

```text
Client C0 local DRAM                 Client C1 local DRAM
  dentry/inode/extent cache            dentry/inode/extent cache
  per-thread SQ/CQ                      per-thread SQ/CQ
  reader epoch slot                     reader epoch slot
             \                           /
              \ CXL coherent control   /
               v                       v
  +--------------------------------------------------+
  | pinned read-mostly publication words             |
  | per-shard command rings / owner epochs            |
  | transaction descriptors / visible commit words    |
  | per-host size high-watermarks / reader epochs     |
  +-----------------------+--------------------------+
                          |
  +-----------------------v--------------------------+
  | device DRAM                                      |
  | persistent delta/redo logs (if PLP contract)     |
  | hot immutable metadata and data                  |
  | small-write coalescing                           |
  +-----------------------+--------------------------+
                          | async large-unit flush/fill
  +-----------------------v--------------------------+
  | NAND / current file-backed functional model     |
  +--------------------------------------------------+
```

control plane 不等于“所有 metadata 都被所有 CPU 频繁写”。publication words 是 read-mostly；每个 mutable
queue/epoch slot 有明确单写者并 cache-line 隔离。数据 plane 的 ordinary published extent immutable；
persistence plane 按 sequence 和 transaction commit 推进。

## 13. 正确性验证矩阵

### 13.1 小型 semantic tests 先于 IO500

IO500 是 workload/应用数据 oracle，不是完整 POSIX 线性化检查器。每次协议修改先执行：

| 类别 | 必测 history / invariant |
|---|---|
| metadata cache | C0 cache lookup，C1 create/rename/unlink，C0 下一次不得 stale hit |
| same-range write | 两 writer 唯一 publication order，最终 descriptor/payload 同一 generation |
| disjoint write | 两 writer 可重叠，无 shared data lock/cross-range snoop |
| read vs publish | read 全部来自 old 或 new immutable range，不拼接 |
| rename | source/destination 在单 commit point 切换，含跨 shard crash cuts |
| open-unlink | 新 lookup ENOENT，旧 fd 持续可用，last close 后才 retire |
| truncate | write/truncate epoch、tail zero、旧 reader lifetime |
| retry | commit 后 lost reply，同 op-id 重试返回同一终态 |
| reclaim | 全 host epoch退出并 range revoke 后才能 generation++ reuse |
| persist | V/D 每个 cut point；ACKed durable target 不丢，visible-only 可整体回滚 |

测试 payload 正确性使用 harness 已知 byte pattern 直接比较，不需要把 FNV 塞回 lifecycle state。

### 13.2 1C1S、2C1S 与 2C2S 的物理定义

- **1C1S：** 一个 client guest/endpoint + 一个 server guest/endpoint。
- **2C1S：** 两个独立 client guest/endpoint + 一个 server guest/endpoint，共三个唯一 host ID。
- **2C2S：** 两个 client + 两个独立 server pool/region；必须分别统计两 server 的 data/commit 工作量。
- host-local 两 RPC owner test 只属于 pre-BI semantic gate。
- `mpirun -np 2` 在同一个 guest/OS 上也不等于 2C1S，只能检验双 rank 软件并发。

2C1S 的 IO500 应让每个 client guest 运行一个 rank，并确认两个 QEMU 生命周期与 server 同时重叠。
2C2S 还必须区分“两个 server 都工作”的功能 gate 与“single hot file 跨 range 扩展”的性能 gate。

### 13.3 coherence oracle

| 场景 | 应出现 | 不应出现 |
|---|---|---|
| private writer seal | 与 exact range/owner/op 关联的 dirty handoff/fence completion | success 早于 completion |
| immutable shared read | GETS/shared hit；publication word 需要时失效 | 每次 read 的 data invalidation |
| disjoint write | 各自 range 的必要 traffic | cross-range snoop、global serialized completion |
| same-range writer handoff | owner epoch/generation 全序 | 两个 active writer capability |
| reclaim/reuse | retire epoch结束后的 range revoke | reader仍活跃时 reuse |

保留 read-exclusive 作为 BI proof/negative control，但它不能计入 production 性能。

### 13.4 persistency oracle

每个 result 声明：

```text
success_semantics = visible | durable
visibility_domain = ...
persistence_domain = ...
functional_model_only = true | false
captured_visible_target = ...
recovered_durable_sequence = ...
```

failure injection 至少覆盖 data write、BI seal、data persist、redo persist、commit persist、runtime publish、
reply、client crash、server recovery。恢复检查 namespace、inode、size、extent generation、allocator 和
retire list；不把内部 payload checksum 当唯一 oracle。

## 14. 性能验证与归因

### 14.1 每个 phase 必须保存的指标

| 层 | 指标 |
|---|---|
| application | IO500 phase rate/bandwidth、rank CSV、useful bytes/ops、p50/p95/p99 |
| syscall | handled/rejected/forwarded by type、LegoFS forbidden forward、thread/rank coverage |
| protocol | SQE/CQE、同步 round trips、batch size、retry、fallback、owner migration |
| data | useful/logical/mapped/backing read/write bytes、COW/delta/merge bytes |
| checksum | production payload checksum bytes 应为 0；benchmark/integrity profile 单列 |
| persist | V-D backlog、barrier/fsync、group size、data/log/commit latency |
| contention | per-shard queue、mutex wait/hold、cache-line ownership transfer、CPU time |
| BI | snoop opcode/range/owner、dirty lines、ACK/completion、proof-forced vs required |
| SSD model | hit/miss/readahead/eviction/dirty flush/backing bytes and latency |

### 14.2 接受性能提升的条件

不能只看 aggregate IO500 score。候选必须同时满足：

1. 对应 semantic、coherence、persistency gate 全通过；
2. application `-R/-X` 通过且 LegoFS forbidden forward 为 0；
3. primary phase 指标显著改善；
4. 结构性工作量按预测变化，例如 checksum bytes 从 4 MiB/range 到 0；
5. 没有把 latency 移到未计时的 close/background，并让 `fsync/sync` 语义失真；
6. 1C1S 改善不能以 2C1S shard contention 恶化换取；
7. 正常路径协议状态、round trip、barrier 或全局锁至少一项实质减少，不能用新 fallback 掩盖。

### 14.3 最终热路径预算

| 操作 | 最终目标 |
|---|---|
| cached lookup/stat | 0 RPC；1 个 coherent publication load；0 payload checksum |
| immutable POSIX read | 0 RPC；0 mmap/munmap；1 次 useful copy；0 invalidating data snoop |
| native read | batched SQ/CQ；registered Iov；resident path 0 copy |
| ordinary write | payload 写一次；每 batch 1 submit/complete；0 payload checksum；0 persist barrier |
| publish | 一个小原子 descriptor/commit word；只在同 shard/range 排序 |
| fsync/fdatasync | 对 captured target 一次有序 group commit，而不是每 write 一次 |
| create/unlink | one-shard fast transaction；reclaim 异步 |
| cross-shard rename | 一个 TxnDescriptor commit point；无 global FS mutex |
| reclaim | 每 retire batch 一次 epoch check/range revoke，不按 read RPC release |
| mmap store | 首次 write fault 后普通 CPU store；msync/fsync 才进入 persistence path |

## 15. 方向正确的实施顺序

分轮是为了隔离变量，不是优先选择最短或最方便的修改。

### F0：先让实验不会“测错东西”

- strict base-path/fd syscall ownership；unsupported 返回明确错误；
- `sync/syncfs` coverage 与 per-thread/rank interception census；
- 三 endpoint 2C1S runner 和唯一 host ID；
- logical/backing/checksum/persist/BI/shard counter 分层；
- IO500 每个 phase 可单独运行，smoke 与正式 score 明确分开。

### F1：修正 visibility/durability 和 namespace 语义

- 引入 V/D sequence 与真正的 `fsync/fdatasync/sync`；
- 普通 write 不再逐 op durable，durable profile 保留 persist-before-publish；
- create/rename/unlink 使用单 commit point；
- 去掉 cross-distributor `EXDEV` 限制；
- 完成 open-unlink、truncate epoch 和 crash recovery invariants。

这是性能工作的语义地基，不能为了先跑分而跳过。

### F2：把 proof 设施移出 production 热路径

- durable state 改 append log + checkpoint，支持 group commit；
- trace 改 bounded async ring，correctness profile 可同步；
- production payload checksum 变为 0；
- read-exclusive 仅保留 proof/negative-control profile。

### F3：把 write 改成一次 batched command

- I14 已让 owner-private DAX window 在 fd 内累积，并按 server grouped commit；
- 下一步把 refill/commit 对接为 SQ/CQ command，减少同步等待而不改变 durable cut；
- retry/failure 状态留在慢路径；
- long-lived registered mappings/arenas，消除 per-I/O open/fstat/mmap/munmap；
- 仍保留旧 lifecycle 作为 oracle，不允许 production 动态 fallback。

### F4：semantic sharding 和 allocation ownership

- directory name-hash shard、range shard、per-shard queue/log；
- inode ID、extent、log allocation group 批量领取；
- publication line、queue line、size slot cache-line 隔离；
- 用 IO500 easy/hard 和 2C1S disjoint/same-range检查 scaling。

### F5：immutable read 与 epoch reclaim

- local dentry/inode/extent caches 用 coherent publication version 验证；
- steady-state read 去掉 lease RPC；
- I14 已在受控 POSIX mapping 上用 trusted unmap + batched release 回收 generation；
- application mmap/client crash 仍按 host epoch retire，reuse 前执行 range revoke/fence；
- IOR reorder read、find、MDTest stat/read 全部进入零 RPC 稳态。

### F6：分离 semantic granularity 与 DAX backing layout

- 64 KiB page/delta 与 1–4 MiB extent 分开；
- host payload 保持 DAX；device DRAM coalesce、cold fill、resident policy独立优化；
- 先修正 `ssd-stream` 计数，再做 residency/latency/depth sweep；
- 只有实验证明收益后才固定 policy 阈值。

### F7：暴露 3FS 风格 native Iov/Ior API

- POSIX 保持兼容与 IO500 基准；
- per-thread/per-NUMA SQ/CQ；
- registered Iov 与 batch completion；
- metadata layout 在 open/register 后缓存。

### F8：独立实现 kernel-integrated MAP_SHARED

- fault-time write ownership、stable DPA、dirty tracking；
-跨 host PTE revoke、mapping epoch、truncate/unlink；
- `msync/fsync` persistency；
- 不把该路径塞回 LD_PRELOAD 内部 mmap。

## 16. 第一批可证伪假设

后续每轮从下面选一个主假设，不同时修改多个层次：

1. **F0 syscall census：** I09 已捕获并修复 `sync` escape；strict IO500 smoke 的 LegoFS forbidden
   forward 继续固定为 0，升级 workload/API 后必须重跑。
2. **F1 V/D：** 将普通 write 从 durable-success 改为 visible-success 后，write barrier/op 降到 0；IOR
   `-e` 仍能让 crash recovery 达到 captured V。
3. **F2 trace/state：** 同一 host multiclient history 在 performance trace 下，不再出现 122 state-file
   rename 和 406 fsync；checker verdict 保持一致。
4. **F2 checksum：** 删除 production FNV 后，3901 B/4 KiB 请求的 filesystem checksum bytes 降为 0，
   IO500 `-R/-X` 与 generation/BI negative controls仍按预期通过/失败。
5. **F3 write command：** I14 已把多次 write 合为每 server 一次 grouped commit；下一步使 submission/
   completion 异步，并要求 lost reply 与 same-range order不变。
6. **F4 shard：** 2C1S disjoint write 的 overlap 和 aggregate work 接近两倍单 client，且 cross-range data
   snoop 为 0；2C2S 的一个 shared file 在两个 range servers 都有非零工作；same-range 仍形成唯一全序。
7. **F5 read：** I14 已使 stable generation hit 为本地 descriptor/data load并完成 trusted-unmap reclaim；
   还需在 BI guest 上确认 warm-up 后 invalidating data snoop 为 0，并覆盖 client crash/application mmap。
8. **F6 device policy：** 只有在注入 backing miss latency和 residency sweep 后，才选择 4 KiB fill、
   readahead 与 outstanding depth；host payload path 保持 DAX。

## 17. 当前最优先的问题清单

按依赖和风险排序，而不是按修改难度排序：

1. `write/fsync/sync` 的 visibility/durability 仍未分离为 V/D；
2. namespace、lifecycle/layout 和跨 shard rename 缺少单 commit point；
3. open-unlink、truncate/mapping lifetime 仍有 POSIX/回收缺口；
4. grouped commit 的 payload/state persist 仍占主要时间，V/D 前不能直接删 barrier；
5. semantic interval 仍与 512 KiB/1 MiB backing extent 绑定，IOR-hard 不重叠 write 被串行；
6. lifecycle pathname-only placement 使单 hot file 无法利用多 server；
7. global lifecycle/namespace lock 阻止 2C1S/2C2S 扩展；
8. application mmap/client crash 仍缺 revoke/host epoch 的 extent reuse 证明；
9. `ssd-stream` 指标与 latency model 不足以决定 device fill/coalescing policy；
10. application mmap 需要独立的内核映射生命周期设计。

这份顺序意味着第一批修改看起来可能“不直接提高 IO500 分数”，但它们使之后的每一次性能提升
都能被正确归因，并保证优化最终收敛到更少状态、更少同步和更强语义，而不是收敛到一个更快的
proof harness。
