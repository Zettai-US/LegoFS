# CXL/BI 平台溯源与标准路径审查

日期：2026-08-17  
状态：标准可见的功能基线已建立；不构成 CXL wire-level 合规、掉电持久性或硬件性能证明

## 结论

本轮审查把问题分成了三类，不能混在一起：

1. 我们在 IO500 优化中引入的硬件捷径已经全部回退。这些改动包括 QEMU 直接 RAM
   映射、CXLMemSim 私有 64 KiB grant/residency 协议，以及 Linux 强制 4 KiB devdax
   对齐和伪造的额外 flush 完成点。它们不能继续作为性能基线。
2. 作者提供的基线本身存在标准路径缺口：ACPI 没有声明 BI CFMWS、链路没有一致地进入
   256B flit、Type 3 没有暴露/执行标准 BI Decoder、RHCT 没有 CMO 节点、RISC-V CBO
   在 QEMU 中是空操作、devdax `fsync` 缺少最终持久化排序、CXLMemSim `Fence` 也没有
   刷新 backing store。把标准 Fence 接入长时间并发运行后，又暴露出 SSD cache flush
   阻塞 miss、QEMU clean eviction 与更高 epoch snoop 竞争，以及 holder commit 与 grant
   publication 缺少完整串行化的问题。这些都必须按通用 coherence/persistence 语义修复，
   不能用 benchmark 特判绕开。
3. 修复后的平台仍是功能模型：QEMU 与 CXLMemSim 之间的 TCP MESI v2 是私有适配协议，
   file-backed `ssd-stream` 不是具有 PLP 的物理 CXL-NAND SSD。它可以验证 coherence 与
   进程/主机文件系统范围内的 persist-before-publish 顺序，不能提供真实链路合规或性能结论。

因此，旧的定制硬件 IO500 数字只保留在本地未跟踪排障材料中，并从 Git 历史和当前有效
性能基线中撤销。之后优化 LegoFS 必须从本文记录的标准路径重新测量。

本文的“当前路径”特指 `run-legofs-type3*` 与 `run-legofs-io500.sh` 使用的 Type 3
coherence-v2/HDM-DB 路径。平台原有的单机 `run.sh` SHM/volatile smoke 不启用
coherence-v2，也不在本文的 BI 合规结论内。

## 溯源定义

这里的“作者基线”按用户给出的提交边界定义，不按 Git 的 author 字段猜测：

| 仓库 | 作者提供的边界 | 本轮审查前的本地边界 | 归因方法 |
|---|---|---|---|
| CXLMemSim-riscv | `bfc9d15` | `234fc5d` | `bfc9d15` 已有的问题归作者基线；之后的 runner/IO500 扩展归本地工作 |
| QEMU | `8930574` | `4a2b6fe` | `4a2b6fe` 是对本地优化提交的回退，其树与 `8930574` 相同 |
| CXLMemSim | `c8d3469` | `896acd9` | `896acd9` 是对本地优化提交的回退，其树与 `c8d3469` 相同 |
| Linux | `ed6701f` | `1d5ed847e` | `1d5ed847e` 是对本地优化提交的回退，其树与 `ed6701f` 相同 |
| LegoFS | `a2edd51` | 当前 `main` | 本文只审查硬件/模拟平台；LegoFS 的后续设计与性能变化另行归因 |

可直接复核树边界，不要求工作区干净：

```bash
git -C platform/CXLMemSim-riscv/components/qemu diff --quiet 8930574 4a2b6fe
git -C platform/CXLMemSim-riscv/components/cxlmemsim diff --quiet c8d3469 896acd9
git -C platform/CXLMemSim-riscv/components/linux diff --quiet ed6701f 1d5ed847e
git -C platform/CXLMemSim-riscv show \
  bfc9d15:scripts/legofs_type3_2node.py | grep restrictions
```

最后一条显示作者平台基线已经使用 `restrictions=0xe`。这不是刚才的性能优化引入的。

当前三项底层修复的提交链如下。`tree identical` 表示回退提交的整棵源码树与作者边界
一致，因此后续 A-* 修复不会夹带此前的性能捷径：

| 组件 | 作者边界 | 我们引入的错误优化 | 回退点 | 当前标准修复 |
|---|---|---|---|---|
| QEMU | `8930574` | `9ddab18` | `4a2b6fe`（tree identical） | `046947f`（含 `e858800`） |
| CXLMemSim | `c8d3469` | `d1867e1` | `896acd9`（tree identical） | `f3574f2`（含 `dfff261`、`e1b487a`） |
| Linux | `ed6701f` | `5e577c9bb` | `1d5ed847e`（tree identical） | `86ff73f78` |

平台 runner/table/validator 的当前标准化边界为 `ac0679c`（包含 `94bb621`）。LegoFS 根仓库
只更新平台指针和审计/性能说明；上述提交没有被压扁到 LegoFS 本体，后续仍可按组件单独
审阅与回退。

## 我们引入并已回退的回归

| ID | 层次 | 本地改动 | 问题 | 处理 |
|---|---|---|---|---|
| O-1 | QEMU/TCG | `9ddab18`，direct RAM mapping | 让 TCG load/store 直接命中宿主 RAM，再依赖私有 grant/revoke 修补权限；这绕开了 Type 3 MMIO、逐行 MESI 和标准 guest BI 控制路径 | `4a2b6fe` 已完整回退 |
| O-2 | QEMU + 私有协议 | 同一提交中的 4 KiB residency、64 KiB permission、预取、pin、定制 CBO/flush | 把 benchmark 需要的策略写进硬件模型，并产生真实 CXL 没有的控制接口 | 已完整回退 |
| O-3 | CXLMemSim | `d1867e1`，shared-range/shared-cache/resident 等扩展 | 把共享页映射、endpoint residency budget 和 host-specific flush 变成私有协议语义；性能提高不能归因于标准 CXL | `896acd9` 已完整回退 |
| O-4 | Linux | `5e577c9bb`，强制 CXL devdax `PAGE_SIZE` 对齐 | 平台替文件系统选择 4 KiB 分配粒度，改变了设备公开几何与生命周期约束 | `1d5ed847e` 已完整回退；现在读取真实 sysfs `align` |
| O-5 | Linux/RISC-V | 同一提交在每个 `arch_wb_cache_pmem()` 末尾额外 flush 最后一条 line | 这个指令不是持久化域完成协议，只重复 flush 最后一行，不能代表 device drain | 已回退；改为标准 range clean 后的 `pmem_wmb()` |
| O-6 | runner | tiny 阶段隐式打开 read-exclusive、shared cache file 等隐藏规则 | 同一个 binary 因 benchmark 阶段改变 coherence 策略，破坏可比较性 | 已删除；read-exclusive 只允许显式选择，证明 harness 单独注明 |

相关代码测试继续保留。围绕这些非标准优化产生的 11 份旧 perf 文档已经从 `main` 的全部
可达历史移除，只在本地 ignore 列表下保留，用于排障但不得提交或引用为当前性能证据。

## 作者基线已有、现已修复的问题

### A-1：CFMWS 没有声明设备一致性和 BI

作者平台在 `bfc9d15` 中使用 `restrictions=0xe`：

```text
HOSTONLYMEM | VOLATILE | PMEM
```

它既没有 `DEVMEM`，也没有 `BI`。当前标准路径使用 `0x29`：

```text
DEVMEM | PMEM | BI
```

这与当前共享、持久、由设备发起 back-invalidate 的窗口语义一致。QEMU qtest 直接解析
CEDT CFMWS 并断言字段为 `0x29`。

### A-2：Type 3 私有 coherence 在 guest 启用 BI 之前已经工作

作者 QEMU 的 `coherence-v2=on` 会在设备 realize 时连接私有 MESI server，但 Type 3：

- 没有 `hdm-db` 属性；
- reset 时明确传入 `flitmode=false` 和 `hdmdb=false`；
- data access 不检查 Linux 是否通过标准 BI Decoder Control 启用了 BI。

结果是旧 E2E 能出现名为 BI 的私有 snoop，却不能证明 Linux 配置了标准 HDM-DB。

当前修复：

- Type 3 新增显式 `x-256b-flit` 与 `hdm-db`，并要求它们与 `coherence-v2` 一致；
- reset 后 `bi_enabled=false`；
- Linux 写入标准 BI Decoder Control 后才允许 Type 3 coherent read/write/CBO/Fence；
- 配置不一致或未启用时 fail closed。

### A-3：根端口的 256B 声明互相矛盾

作者 QEMU 的 CXL Root Port DVSEC 固定报告 256B flit，但 PCIe link status 没有对应设置。
Linux 的 `cxl_pci_flit_256()` 检查实际链路状态，因此不会仅凭 DVSEC 文本接受 BI。

当前修复给 root port 添加 `x-256b-flit`，runner 同时在 root port 与 Type 3 endpoint 上
显式开启。qtest 也检查两个 device property 和生成的 firmware table。

### A-4：Type 3 special register writer 吞掉标准 BI 控制写

作者 QEMU 的 common component-register writer 只有在没有 `special_ops->write` 时才执行
`bi_handler()`；Type 3 恰好安装了 special writer。因此即使补上 BI Decoder capability，
Linux 写 `BI_ENABLE/COMMIT` 也不会到达设备状态。

当前修复把 BI Routing Table/Decoder Control 的公共处理放在 Type 3 special writer 之前。
这是作者基线中的潜在分派缺陷，不是新协议设计。

### A-5：ACPI RHCT 不公布 Cache Management Operation

作者 SiFive U ACPI RHCT 只有 ISA String 和 Hart Info 节点，没有 CMO node。Linux 不能从
ACPI 获得 `cbom_block_size`。当前 QEMU 依据 CPU 的 Zicbom/Zicboz 配置生成 ACPI 6.6 CMO
node，并让每个 Hart Info 同时引用 ISA 与 CMO；生产 runner 明确配置 64B Zicbom。

qtest 断言 CMO node 长度为 10、revision 为 1、CBOM exponent 为 6，以及四个 hart 的
依赖 offset。字段布局依据 [ACPI 6.6 RHCT CMO Node](https://uefi.org/specs/ACPI/6.6/05_ACPI_Software_Programming_Model.html#cmo-node-structure)。

### A-6：RISC-V CBO 在作者 QEMU 中是空操作

上游 QEMU 在不模拟 CPU cache 时把 `cbo.clean/flush/inval` 视为权限检查后的 no-op；但本
分支的 Type 3 endpoint 又额外模拟了一个 dirty MESI cache。两者组合后，Linux
`dax_flush()` 无法把 endpoint cache 中的 dirty line 交给 persistence domain。

当前修复保留原权限/地址翻译规则，并把准确对齐的 64B physical cache block 交给目标
MemoryRegion provider。未实现 cache provider 的普通 RAM 仍为 no-op。Zicbom 对 clean、
flush、invalidate 的定义见 [RISC-V ratified CMO specification](https://docs.riscv.org/reference/isa/unpriv/cmo.html)。

### A-7：devdax `fsync` 缺少持久化排序

作者 Linux `ed6701f` 新增的 `dax_fsync()` 只调用 `dax_flush()` 就返回。当前修复在 range
clean 后调用 `pmem_wmb()`，与 Linux 的通用 persistent-memory contract 一致。没有修改
devdax 的 2 MiB 公开 alignment。

### A-8：CXLMemSim `Fence` 不刷新 backing store

作者 `c8d3469` 中的 coherence-v2 `Fence` 只让 MESI engine 释放 dirty holders，随后直接
返回成功；backend interface 没有 flush contract。因此“Fence 成功”不等于 file/SSD backend
完成持久化交接。

当前修复：

- backend 必须显式实现 `flush()`，默认值为失败而不是假定成功；
- SharedMemory backend 委托给现有 `SharedMemoryManager::flush()`；
- `ssd-stream` 刷 dirty resident pages 后执行 backing-file `fsync()`；
- flush 失败返回协议 `IoError`，QEMU 不能继续报告持久成功；
- trace 分开记录 request Fence 与 persistence completion，避免把请求数当成功数。

### A-9：SSD durability flush 会把并发 cache miss 变成错误

作者 SSD backend 的旧 `flush()` 会遍历并 pin 全部 resident pages。A-8 把标准 Fence 真正接入
该接口后，完整 IO500 中一个 flush 会让已满的 512 MiB cache 暂时没有可驱逐页；并发 miss 因而
返回 `IoError`。这不是 NAND 错误，也不能靠增大 cache 或修改 workload 掩盖。

`e1b487a` 改为在 mutex 下截取 dirty-page 集合，`PagePtr` 保证对象生命周期，原有 page state
负责与同页 eviction/write 串行；clean page 保持可驱逐。flush 仍对边界时刻的全部 dirty pages
完成 writeback 和 backing-file `fsync()`，没有削弱 Fence durability。对应单元测试覆盖满 cache、
并发 flush/miss、再次写脏和失败传播。

### A-10：clean eviction 与更高 epoch BI 竞争被误判为协议错误

IOR-hard 中 QEMU 可能先截取 clean cacheline 准备 `PUTS`，同时更高 epoch snoop 已把该 line
invalidate。旧 adapter 随后把 server 对迟到 `PUTS` 的 `InvalidState` 直接当成 fatal，造成 partial
write 和 guest fault。两次失败请求都与模拟器的两个 invalid-owner 终态精确对应，新增 snoop
证据确认本地 line 已被更高 epoch 取代。

`046947f` 只在本地保留了同地址、更高 epoch 的 snoop marker 时接受这类迟到 release；无该证据
的 ownership/status 错误仍 fail closed。修复没有改变 64B coherence unit、grant 权限或持久化
顺序，并通过固定规模、官方 300 s hard-only、QEMU unit/cache 和完整 readback 门禁。

### A-11：holder commit 与 grant publication 缺少同一串行边界

原 server 在进入 per-line transaction serialization 之前预留 holder transition，并可能在 grant
已经 commit、但 response 尚未完成 publication 时让同 endpoint 的后续请求越过该 grant。这会让
directory、session holder 记录和 client 可见权限短暂采用不同顺序；增加重试或放宽错误只会掩盖
协议缺口。

`f3574f2` 把 holder reservation 移入 MESI per-line critical section，并为每个 connection 串行化
grant publication；只有 holder reconcile 与 publication barrier 都成功才返回 grant。失败仍为
`IoError`，没有假成功。测试显式阻塞第一个 grant delivery，证明第二个 holder-changing 请求不能
越过，并检查 duplicate/replay、backpressure、timeout 和最终 holder/directory 一致性。

### A-12：cacheline grant 与实际访存之间存在撤权竞争

QEMU 私有 MESI 客户端的最初导入 `2ae7a5a` 已经把以下情况作为 guest memory failure：
`GETS/GETM` 成功安装 line 后、1/2/4/8-byte load/store 真正取得 cache lock 前，更高 epoch 的
合法 snoop 撤销或降级了该 line。10C1S IOR-hard-read 实际触发
`CXLMemSim v2 load grant was invalidated`，随后 guest access fault 和 MPI rc=11。该缺陷不是
LegoFS delete 改动或后来 direct-map 回退引入的。

CXL 3.1 §3.3.3 将 HDM-DB host caching 按 cacheline 跟踪，并要求同地址的冲突请求等待对应
BISnp/BIRsp 完成；竞争应由 coherence ordering 解决，不能变成普通 coherent memory load 的
访问 fault。当前修复让 grant 状态检查与实际小粒度访存共用 `state_lock → cache_lock` 串行边界：
snoop 先完成时重新走既有 GETS/GETM，访存先取得 lock 时 snoop 在该次访存后完成。它没有新增
opcode、权限、cacheline 粒度、持久化完成点或 workload 规则。

QEMU cache/协议/Type-3 单测分别为 14/14、10/10、5/5；cache race 套件连续 100 轮通过。
10C1S 官方规模 hard-only 门禁为 write 0.000879 GiB/s（330.349 s）、read 0.001633 GiB/s
（177.942 s），IOR readback、MPI 和物理 CXL 证据通过，121,717 次 `SNP_INV` 下 timeout、
protocol、delivery、server-copy failure 均为 0。

## 当前标准可见的功能链

当前 guest 可见路径为：

```text
ACPI CEDT CFMWS = DEVMEM | PMEM | BI (0x29)
        +
root port 与 Type 3 endpoint 均为 256B flit
        +
Type 3 暴露标准 HDM-DB BI Decoder
        ↓
Linux cxl_bi_setup() 写 BI_ENABLE/COMMIT
        ↓
QEMU Type 3 才开放 coherence-v2 data path
```

当前持久化功能链为：

```text
LegoFS payload write
  → devdax fsync(range)
  → dax_flush(range)
  → RISC-V cbo.clean，每次准确 64B
  → QEMU Type 3 dirty PUTM 到功能模型
  → Linux pmem_wmb() / RISC-V FENCE
  → QEMU persistence-provider handoff
  → CXLMemSim Fence：清空 dirty ownership
  → SSD-stream flush dirty pages + backing-file fsync
  → Fence completion
  → LegoFS durable metadata state / publish
```

这个顺序可以证明当前进程和宿主文件系统模型内的 `data persistent → metadata publish`。
它不能证明真实设备的 ADR/eADR/PLP 边界，也不能证明宿主掉电后的介质恢复。

## 私有适配协议与真实 CXL 的边界

这是本轮最重要的限制，不允许在论文或性能结论中省略：

| 项目 | 当前实现 | 真实 CXL 语义 | 可宣称范围 |
|---|---|---|---|
| transport | QEMU 与 CXLMemSim 间 TCP、固定私有 frame | CXL.mem transaction/link layer | 只能称功能适配器 |
| dirty BI data | 私有 `SNOOP_ACK` 携带完整 64B | dirty host data 通过 MemWr 返回，并在满足顺序后发送 BIRspI | 只证明数据与 snoop ID 的关联及顺序，不是 wire encoding |
| cache timing | 每条 64B GETS/GETM/PUTM 通常形成同步 TCP transaction | CXL link 可流水并行，有真实 credit/queue/link latency | 不可外推带宽或延迟 |
| `cbo.clean` cache effect | 当前 provider 写回后从私有 cache 中移除该 line | clean 与 flush 在是否 invalidate 上有区别 | 功能上保守，cache 命中率/流量不精确 |
| range persist scope | 当前通用 client Fence 会先释放该 endpoint 尚存的全部 M line | range clean + persistence barrier 不应隐式写回未选中的脏 range | 可能过度持久化，不能据此宣称精确 crash-matrix 覆盖 |
| persistence | SSD-stream dirty-page flush + host `fsync()` | 由设备声明的 persistence domain、PLP 和介质保证 | 只能称 file-backed durability model |
| NAND | 文件和延迟/缓存功能模型 | FTL、介质并行度、program/erase、GC、掉电恢复 | 不代表物理 CXL-NAND |

[CXL 3.1](https://computeexpresslink.org/wp-content/uploads/2024/02/CXL-3.1-Specification.pdf)
将 HDM-DB 定义为 256B flit 下使用 CXL.mem BISnp/BIRsp 的 coherence flow。本平台当前验证
的是与该 flow 对应的状态转换，不是 flit、credit、BISnp/BIRsp 包或物理链路。

另外，2-node proof 为了确定性地产生 dirty back-invalidation，只在 node0 显式使用
`coherence-v2-read-exclusive=on`。这是证明策略，不是 IO500 默认策略，也不是 CXL 标准要求；
IO500 runner 默认关闭，除非命令行明确请求。

## 不能掩盖的 recovery authority 边界

当前 runner 把 payload 放在共享 CXL Type 3 region，却把每个 LegoFS server 的 lifecycle WAL
与 recovery base 放在该 guest 的 `/state/legofs-data`。`/state` 是每个 server 独立的 4 GiB ext2
virtio image；所以 metadata `fsync` 的 durable endpoint 是 server-local state disk，不是共享 CXL
persistence domain。

这可以验证单次运行中的 syscall、coherence、persist-before-publish 和同一 server 的 recovery
代码路径，但**不能**证明 server 故障后由另一 server 接管，也不能把当前多 server 拓扑称为共享
metadata authority。来源也必须区分：本地 state image 是平台 workflow `234fc5d` 引入的集成
选择；lifecycle WAL/delta 从 LegoFS `3fd00e8` 开始演进，都不是作者已经提供的共享 CXL recovery
authority。

write-set、group commit 或 checkpoint 优化只能减少这条路径的 CPU 和写放大，不能修复该边界。
在声明 multi-server failover 或真实介质 durability 前，必须把每个 server 的权威 log 放进共享
持久区域并遵守标准 Fence/commit ordering，或提供等价的持久副本；不得用 QEMU 私有规则、
volatile host cache 或 benchmark 特判替代。

## 当前实测基线及分层归因

最新通过结果：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs/
20260817T052858.048477Z-1864103/result.json
```

配置是 1 client + 1 LegoFS server、两台并发 `qemu-system-riscv64 -M sifive_u`、每台
256 MiB Type 3、CXLMemSim `ssd-stream`、65,536 B 单次 write/read。结果：

| 指标 | 实测 |
|---|---:|
| write | 2.387201 s，0.026 MiB/s |
| read | 0.632482 s，0.099 MiB/s |
| GETS / GETM / PUTM | 1,024 / 2,188 / 1,164 |
| dirty `SNP_DATA_INV` / model ACK / completion | 1,024 / 1,024 / 1,024 |
| request Fence / persistence completion | 690 / 690 |
| timeout / protocol / delivery / copy failure | 全部 0 |
| 残留 binding / 进程 | 0 / 0 |

这些数据已经足以解释“为什么特别慢”，但还不足以给每层分配精确百分比：

| 层次 | 直接证据 | 已确认结论 |
|---|---|---|
| LegoFS layout | 64 KiB 被拆成 4 个 16 KiB logical extent；真实 devdax alignment 为 2 MiB；backend 分配 8 MiB | 物理 mapping envelope 放大 128 倍，extent 生命周期和分配粒度是 LegoFS 的明确问题 |
| LegoFS persistency | 3,085 B state log、13 次 state-log barrier；payload checksum scan 为 0 | checksum 已不在热路径；小量 metadata 仍有较多 durability boundary |
| QEMU/private adapter | 64 KiB read 恰好产生 1,024 个 GETS，即每 64B 一个同步模型请求 | 当前读性能主要测到串行 TCP cacheline transaction，而不是真实 CXL 带宽 |
| coherence handoff | 1,024 次 dirty BI，且每次携带 64B model data | 正确性证据强，但同步请求数量本身造成模拟器开销 |
| CXLMemSim persistence | 690 个 Fence 均完成 backend flush | 持久化不再是假成功；其耗时需下一轮增加分层 latency histogram 才能量化 |
| QEMU/TCG | 全部 CPU、PCIe/CXL、Linux 在 TCG 中运行 | 端到端秒数不能外推到硬件 |

所以当前性能数字只能用于同一标准功能模型下的 LegoFS A/B。下一轮应先减少 LegoFS 的
extent 数、mapping envelope 浪费和不必要的 durability boundary；模拟器的同步 TCP 开销必须
单独计量，不能通过重新加入 guest 可见的 benchmark 专用捷径来掩盖。

## 验证门禁

本轮代码已经通过：

- 平台 Python：88/88；
- QEMU Type 3/MESI unit tests：5/5、10/10、14/14；cache race 套件另连续运行 100 轮；
- QEMU SiFive U CXL qtest：2/2，包含 CFMWS `0x29`、root/endpoint 256B 和 RHCT CMO；
- CXLMemSim coherence tests：23/23；
- Linux `drivers/dax/device.o` 构建；
- 完整平台构建；
- 上述 1C1S 两 QEMU E2E，严格验证
  `direct unmap < snoop < model ACK < dirty completion < store_direct_success`，随后最终审计
  确认所有 extent 为 `published`、无 active mapping/lease/pending operation。

注意 `store_direct_success` 是 lifecycle direct 写回阶段的成功点，不是 wire-level `BIRspI`，也
不是单独等价于完整文件系统 transaction commit；最终 published inspection 才验证操作结束状态。

## 后续优化的硬门槛

1. 不得恢复 host direct RAM mapping、私有共享页 grant、强制 4 KiB devdax 或隐藏 benchmark
   策略。
2. 每个性能候选先通过标准配置 qtest、coherence/persistence unit test 和 1C1S E2E，再进入
   IO500 分阶段 A/B。
3. 优先改 LegoFS 的通用机制：owner 可安全原地写的判定、未使用范围原地写、extent 合并与
   生命周期、close/fsync group commit；不能按 IO500 phase 写特殊分支。
4. 模拟器若做 batching，只能合并内部 transport/event scheduling，同时保留 64B coherence
   可观察语义、顺序、错误与最终状态；结果仍需标记为模拟器性能。
5. 在做精确掉电/crash matrix 前，需把 persistence barrier 与“释放 endpoint 全部 M line”解耦，
   使 `fsync(range)` 不会把未选中的 dirty range 提前持久化。
6. 正式 IO500 的 easy/hard/rnd4k/mdtest/find 全阶段必须在本次审查后的统一 binary 上重跑。
   旧 direct-map/residency 数据不得进入当前 aggregate 或排行榜比较。
