# LegoFS CXL Persistence Handoff Design

状态：已确认的下一性能切片；文档不提交

日期：2026-09-04

范围：LegoFS 应用层 CXL-shm 协议；QEMU、CXLMemSim、Linux、固件和硬件 ABI 保持冻结

## 1. 问题与证据

`directmut-v99-bakery-multiparticipant-2c1s-tiny-20260904-r1` 已恢复 shared-parent
多 participant fast path，13 个 tiny phase 全部完成。相对错误的单 producer v98，hard-write 从
46.7257 s 降到 20.6232 s，hard-delete 从 55.6601 s 降到 11.3401 s，serving command 从
562 降到 136。

剩余 payload persistence 仍包含不必要的第二次遍历。v99 中 packed-small 的 204 个 4 KiB
dependency 共 835,584 B，FileAuthority coherent acquire 为 5.055805 s，随后 authority persist
为 13.334073 s。两者是同一批 immutable bytes 的两次完整 cacheline traversal。完整 writer
ownership 曾在 v95/v96 因缺少正式的跨 host endpoint handoff 与并发 serving/CXL access 冲突，
所以不能直接恢复。

下一候选是：writer 在撤销全部写别名、完成 immutable seal 后，由绑定到单一 CPU 的 host-local
worker 提前 clean exact ranges；仅最终 provider drain 在 authority 明确暂停该 client lane 并确认
SQ/CQ quiescent 后执行，随后通过既有 CXL receipt 关闭 dependency。目标是删除 authority
coherent-acquire traversal，并把 cacheline clean 与 IO500 的 300 秒写窗口重叠，不改变 V/D、
recovery 或 `fsync` 语义。

`arena-independent-cut-v140-10c1s-standard-r1` 已证明把 clean 全部推迟到 phase-end handoff 会使约
220--250 MiB cacheline 工作集中在 fsync 尾部，第一阶段超过 600 秒门禁；相同平台早期 v137 将
clean 分散进运行窗口后 `ior-easy-write` 可在 435.476 秒完成。v137 后续 CQ stall 不能作为正确性
证据，因此这里只复用其时间重叠原则，保留之后修正过的 generation-bound handoff、receipt 和
independent arena grant cut。

## 2. 非目标

- 不把 timeout、mapping loss、进程退出或 `STOPPED` 当作 handoff、durability 或 fencing 证明。
- 不复用 `CleanStopCertificate` 或 `PhysicalIsolationCertificate`；persistence handoff 只授予一次
  临时的软件访问排他期，不能授权 takeover、memory reuse 或 host isolation。
- 不新增 CXL opcode、vendor callback、PUTM/GETS/FENCE 语义或模拟器特例。
- 不在普通 read/write/open/stat 热路径加入每次 remote command。
- 不修改 namespace、FileId、direct metadata、bakery membership 或 MPI 协议。

## 3. 最小共享 ABI

每条 CLIENT_FS lane 在现有 4 KiB writer header 的空闲且 cacheline-disjoint 位置增加三个 64-bit
little-endian word：

```text
client-owned persist_request_generation
client-owned persist_release_generation
authority-owned persist_grant_generation
```

三者初始为 0，只允许向前推进，且绑定现有 lane descriptor 中的
`format_generation + session_generation + lane_generation + lane_role`。layout digest/version 随 offset
变化。client 只能写 request/release；authority 只能写 grant。

一个稳定 idle cut 满足：

```text
request == release == grant
```

第 `g` 次 handoff 使用 `g = request + 1`：

```text
IDLE(g-1)
  worker: after immutable seal, validate and clean exact ranges on one bound CPU
  client: close local application admission; wait own SQ/CQ balanced
  client: release-store request=g
REQUESTED(g)
  authority: stop polling this lane; wait busy=false and exact SQ/CQ balanced
  authority: release-store grant=g
GRANTED(g)
  client: acquire-load grant=g; on that same CPU execute one final provider drain
  client: release-store release=g regardless of persist success
RELEASED(g)
  authority: acquire-load release=g; resume this lane
IDLE(g)
```

generation 不能回绕；`request < release`、`grant > request`、跳号、descriptor identity 变化或非
CLIENT_FS lane 均 fail closed。等待可以被外部取消并返回错误，但 timeout 永远不能写 grant、release
或允许继续使用不确定 lane。

## 4. 本地与 authority admission

`LegofsClient` 使用 process-local application admission。每个 syscall 在进入 LegoFS state/data path
前登记 active；writer final-drain boundary 关闭新 admission，并等待除当前 boundary syscall 外的
active 调用退出。提前 clean 只访问已经撤销全部 write-capable alias 的 immutable ranges，允许与
其他地址上的 serving/data access 重叠；final drain 与 receipt 边界仍不和同一进程的 direct
mapping、SQ/CQ 或 payload access 重叠。

RISC-V `FENCE` 只为执行它的 ordering agent 排序先前 CBO。split clean/drain 因此不能依赖“线程通常
不会迁移”：专用 worker 必须在第一条 CBO 前绑定到一个 CPU，并在 drain 前重新验证当前 CPU。
绑定或验证失败均不产生 receipt。一个无关 fence 可能让已经 clean 且 immutable 的 bytes 更早进入
persistence domain，但不会破坏正确性；系统仍只在本 worker 的最终 drain 后签发 receipt。

authority progress 在读取普通 SQ 之前先检查 request/release。看到新 request 后，不再为该 lane
取得 dispatch permit；等待已有 `ActiveLane.busy` 归零，并验证四个 cursor 完全相等，才发布 grant。
grant 有效期间该 lane 只允许读取 request/release handoff word，不轮询 SQ、不发布 CQE。当前 production
direct-mutation background polling 已关闭；显式 prefix apply 由该 lane 的 SQ command 触发，因此
SQ quiescence 同时排除 authority 对该 requester direct arena 的新访问。若以后启用 background apply，
它必须先消费同一个 admission，不能绕过本协议。

该排他期只保护软件访问路径。平台能力仍必须证明正式 coherent shared-memory aligned load/store、
mapping attributes 和所选 writer persistence primitive。functional QEMU+BI 结果继续标记
`physical_hardware_evidence=false`。

## 5. durability 与失败语义

writer worker 在普通运行窗口中 clean 每个 sealed cohort，但不据此声称 durability。`GRANTED(g)`
内只执行同一 ordering agent 的最终 drain。成功只产生本地 provider receipt；authority 尚未接受
receipt 时，这些 bytes 只是 durable orphan。client 必须先 release handoff，再通过正常 CXL SQ/CQ
提交 receipt，否则会在被暂停的 lane 上自锁。receipt 完成不触发 `apply_visible`：V 已经通过 CXL
overlay 可达，A 只由 read/conflict/fsync/sync/teardown 等语义边界按需推进。物理 persistence cohort
大小不得成为 namespace publication barrier。

若 persistence 失败，client 仍 release 临时 handoff，使 authority 可以恢复 serving，但不提交成功
receipt；对应 dependency 保持 open，`fsync`/sync 返回 EIO 或继续按既有 fail-closed 策略等待。
authority crash 或 client crash 期间未完成的 generation 在 recovery 中不构成 durable authority；
恢复仍只接受 continuous dependency-closed D prefix，并重建 `V=D`。

## 6. 性能与验收

候选只在 `WRITER_RECEIPT` 明确配置下启用，`auto` 在通过门禁前仍为 `PLACEMENT_ROUTED`。验收必须同时
满足：

1. TLA+ single-feature-deletion suite 证明 clean 前 immutable seal、全部写别名撤销、clean/drain 同一
   ordering agent、request/grant/release ownership、receipt-before-D 和 continuous D prefix 均为
   最小必要条件；
2. native two-mapping test 证明 request/grant/release ownership、SQ/CQ drain、重复/跳号/旧 generation
   fail closed，且 timeout 不能伪造 release/grant；
3. syscall test 证明 final-drain boundary 阻止本进程并发 data/control access，immutable clean 可提前，
   drain 后先 release、后 receipt；
4. 一次 2C1S QEMU+CXL-BI tiny，600 s 上限，13 phases 完成、V=D、pending=0、零 post-ready
   TCP/tarpc/fallback、零 timeout/protocol error；
5. packed-small `writer_persisted_direct_items > 0`，authority payload acquire/persist 均为 0，handoff
   request=grant=release，SQE=CQE；
6. 与 v99 paired directional comparison 中 write 相关 primary 改善大于
   `max(5%, 2*rMAD)`，protected read/stat median regression 不超过 3%。单次明显负信号立即停止，
   不以重复实验掩盖。
