# LegoFS Command-free RO Open/Read/Close Implementation Plan

状态：执行中；文档不提交

日期：2026-09-02

## 目标和当前证据

在不修改 QEMU、CXLMemSim、Linux、固件或 CXL 协议的前提下，让满足条件的
`open(existing, O_RDONLY) -> read/pread -> close` 从 syscall 入口开始不提交 CXL SQE，
数据和 runtime metadata/layout 均由已协商的 coherent CXL mapping 直接读取。

`v7-startup-fix-2c1s-metadata-smoke-20260902-r1` 已证明启动不再随 64 GiB capacity 扫描，
但 213 个 command 仍累计产生 33.088831 s CQ wait，平均 155.347 ms/command；持久化等待仅
1.113454 s。每个 rank 的 hard-read 仍提交 32 个 `OPEN_LIFECYCLE_PATH`，全局另有 2 个
batched close command。下一候选必须删除这些 command，而不是调整 CQ sleep、gate 或硬件。

## 不变量

1. 只处理 existing、single-authority local、regular、纯 RO OFD；create、truncate、directory、
   symlink、remote-home、跨 authority、锁已物化及不支持的 flags 保持原 CXL SQ/CQ 路径。
2. direct layout 是 runtime visibility，不是 recovery authority。恢复先接受 durable lifecycle/
   metadata prefix，重建 layout publication，再开放 ServingGate。
3. reader 在第一条 Gate/root/ref load 前进入 lane admission；布局、inode、RootAnchor 与 Gate 必须
   联合重验证。成功 OFD 将 admission 转成 authority-wide read epoch，dup 共享同一 OFD/epoch。
4. pilot 中凡已暴露给 direct layout 的 generation 均设置 fail-closed mapping guard，server lifetime
   内不复用；timeout、mapping loss、进程失联均不能清除 guard。容量不足只允许 CXL command fallback。
5. published payload extent immutable；client 只接受 fixed-width little-endian、完整 identity、
   generation、bounds、region 和 publication descriptor 验证全部通过的记录。
6. direct OFD 以 FileId 而不是 path 绑定。unlink/rename 后已捕获的 immutable generation 在 epoch
   结束前仍可读；新 path lookup 服从最新 dentry root。需要 advisory lock 时先用 CXL command
   materialize authority OFD state。
7. direct failure不得改变 POSIX errno；fallback 仍只能走 CXL SQ/CQ，不能走 TCP/tarpc/Blob TCP。

## Phase A：最小性能证伪切片

### A1. v12 runtime layout ABI

- 在现有 256 MiB metadata segment 内新增独立 layout subrange；anchor、dentry、inode、layout 四段
  均按 protection granularity 分离，layout digest 与 serving format generation 同步升级。
- 新增 immutable `DirectFileLayoutRoot` 与 `DirectFileLayoutEntry`。root 绑定 FileId、server epoch、
  fixed range length、layout epoch、entry count 和连续 entry refs；entry 绑定 logical range、extent/
  generation、mapping placement、physical ref、publication descriptor ref 和 checksum。
- 单文件最多 64 ranges，与现有 snapshot 上限相同；记录 append-only、不覆盖。超限或 segment 满
  fail closed 到现有 fused open command。

### A2. lifecycle -> runtime publication

- 安装独立 `LifecycleLayoutPublicationSink`，不能把 runtime layout 当成 durable lifecycle log。
- durable lifecycle commit 完成后，先发布/撤销 coherent extent descriptor，再在 direct metadata
  RootAnchor odd/even window 中发布 immutable layout，并让随后 inode after-image 的 `layout_root`
  指向它。
- 对将被 direct layout 暴露的 extent，在同一 durable lifecycle state 中设置保守 mapping guard；
  旧 generation retirement 不能走 auto-recycle。
- startup 从 recovered lifecycle state 生成完整 layout after-image，再重建 metadata root，最后
  `SERVING`；fresh startup 不扫描 payload capacity。

### A3. lane epoch 与 direct open

- 将现有一次性 read admission 改为 lane-local refcount；第一位 reader发布 `ENTERING`，捕获 root
  grace，最后一位 reader才发布 `INACTIVE`。持久 OFD token 只能前向一次释放。
- `CxlServingClient::direct_open_ro` 在同一个 call gate 内执行 path/inode/layout direct read与最终
  Root+Gate 重验证；成功不分配 request_id、不发布 SQE。
- client 由 direct layout 构造现有 read-cache entries，直接读取已经映射的 lifecycle region；
  `close` 在最后一个 OFD alias 时先撤销本地 view/cache，再释放 epoch，不发 close command。
- direct-open 计数必须区分 attempt/hit/fallback、open/close commands elided、epoch acquire/release、
  layout roots/entries loaded 和 capacity rejection。

### A4. 快速门禁

1. 先写 codec/bounds、Root+Gate race、epoch refcount、direct-mapped no-reuse、open-unlink、dup-last-close
   和 fallback equivalence 失败测试。
2. 仅运行本地轻量测试；Rust 全构建和 QEMU 只在 `vlm-server`，使用 payload-only 增量构建。
3. 首个 QEMU 实验只跑一次 2C1S metadata-smoke hard-write 前置 + hard-read。必须同时满足：
   - 64/64 eligible read opens command-free；2/2 clean read close batches消失；
   - read bytes、files、SQE/CQE、publication及 epoch acquire/release 全部闭合；
   - post-ready TCP/tarpc/fallback/unsupported 为零；
   - `mdtest-hard-read` 相对当前 0.008341 kIOPS 出现明确 `>20%` 正信号。
4. 任一结构条件不满足或改善不超过 20%，立即停止 QEMU 扩样并回到代码/计数定位；不跑多组。
5. 首轮有信号才跑第二次 confirmation；两次同号且无 protected phase >3% 回退，才进入 Phase B。

## Phase B：产品化正确性和回收

- 将 layout retirement 与 per-authority grace sequence 绑定；authority 扫描 captured active lane
  membership，只有不存在可能看到 retired root 的 reader且现有 range/snapshot lease也已结束时，
  才清 mapping guard并进入 durable forward-only reuse。timeout 永远不是 grace proof。
- descriptor 失效时按 FileId 在同一 epoch 下直接读取最新 inode/layout；若 inode已 unlink，则继续
  使用 open 时捕获且受 epoch保护的 generation；不得按旧 path 重查。
- advisory locks、OFD metadata mutation和需要 server ownership 的操作先 materialize authority pin；
  fork 只做本地 inherited 标记，首个 LegoFS syscall 经 host-agent handoff/lazy rebind。
- 增加 crash/restart、clean stop、失联 quarantine、rename/hardlink、concurrent COW publish、layout
  capacity、stale generation与多 client grace测试；FunctionalModelOnly 证据不得冒充物理硬件。

## Phase C：逐级 IO500 接受

- Phase B 完成后依次只跑 2C1S tiny 全阶段、4C1S、6C1S；每一级先一组，明显失败立即停。
- 只有 scale curve 正常且所有 correctness/evidence gate 通过，才跑 10C1S 完整 official workload。
- 正式 A/B 才使用 paired runs：`rMAD=1.4826*MAD/median`，primary improvement
  `>max(5%,2*rMAD)`，protected median regression `<=3%`；噪声过大标记 inconclusive 后定位，
  不用追加样本掩盖竞争态。
