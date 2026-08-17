# I18：CXL 脏行回写流水化

状态：`ACCEPTED`
日期：2026-08-16

## 问题

10 client + 1 server 的固定 IOR-hard 写入共 160 条 47,008 B record。正确的 Zicbom 路径需要回写
221,176 条 64 B 脏行；旧 QEMU 对每条 `CBO.CLEAN` 都执行一次同步 `PUTM -> TCP response`，使
`direct_write_payload_persist` 占 5.049 s，write phase 为 16.835 s。这里的必要工作是 221,176 条脏行，
不必要工作是同样多次串行网络往返。

## 修改

- `CBO.CLEAN` 将去重后的脏行交给 4 个固定 writeback worker，不等待单条响应；
- `CBO.FLUSH/FENCE` 先阻止新的 endpoint operation，排空全部回写及响应，再发送 protocol `FENCE`；
- 普通 load/store/atomic 在越过未完成回写前先 drain，保持同 endpoint 的程序顺序；
- request ID 的分配与首帧发送由一个短临界区绑定，等待响应不持锁，既保证 wire order，又允许响应
  乱序完成；
- 任一 worker 错误使队列 fail closed，fence 不得成功；shutdown 先 drain/stop worker，再断开连接。

没有改变 payload、extent、generation、commit 或 durability 语义，也没有增加 Blob/TCP payload 路径。

首个并发 candidate 暴露了真实协议错误：request ID 在锁内分配、在另一个锁内发送，线程竞争可让
`N+1` 先上 wire，server 正确拒绝并导致 guest access fault。该失败结果保留为
`hard-smoke-failed-pipelined-unordered-request-id`；修复后单元测试同时要求多个请求在响应前已上 wire、
wire request ID 严格连续、响应可以逆序。

## 验证

平台和结果均位于 `giga2:/root/legofs/platform/CXLMemSim-riscv`。旧的
`/root/io500-legofs-cxlmemsim` 未参与源码、构建或运行。

- QEMU CXL cache unit：13/13 通过；新增 peer 在收到两条 `PUTM` 前不回复任何一条；
- CXLMemSim server/trace/TCP targeted tests：3/3 通过；
- 三次 10-client QEMU + MPI + CXLmemsim SSD-stream + BI E2E 均 `status=passed`；
- IO500 application integrity verifier 均通过；固定 160-record semantic smoke 按预期标为 `INVALID`，
  不作为官方 score；
- 每次 11 个 endpoint registration，Blob/staging/legacy payload 为 0，payload checksum scan 为 0；
- timeout、protocol error、delivery failure、server-copy failure、forbidden BadFS forward 均为 0；
- 结束后 active binding、read lease、pending operation、quarantine 和残留进程均为 0。

## 前后性能

基线：`hard-smoke-fixed-page-direct-publish-zicbom-serial-clean`。candidate：
`hard-smoke-fixed-page-direct-publish-zicbom-pipelined4-run1..run3`。

| 指标 | 串行基线 | candidate 三次 | candidate 中位数 | 变化 |
|---|---:|---:|---:|---:|
| IOR-hard write time | 16.835 s | 12.470 / 12.251 / 12.421 s | 12.421 s | -26.22% |
| IOR-hard write | 0.000420 GiB/s | 0.000569 / 0.000578 / 0.000575 | 0.000575 | +36.90% |
| payload persist | 5.049014 s | 2.175946 / 2.056469 / 1.985618 s | 2.056469 s | -59.27% |
| direct-write total | 7.027875 s | 4.120937 / 3.978177 / 3.937896 s | 3.978177 s | -43.39% |
| IOR-hard read time | 12.520 s | 13.286 / 12.647 / 12.433 s | 12.647 s | +1.01% |
| IOR-hard read | 0.000568 GiB/s | 0.000534 / 0.000561 / 0.000572 | 0.000561 | -1.23% |

三次 candidate 的 `PUTM=221176`、`GETM=238693`、`GETS=119595` 完全相同，因此提升来自等待重叠，
不是少做 durability/coherence 工作。candidate 还正确记录了 310 次 request fence；旧结果中的 0 是
计数遗漏，不是旧路径没有 fence。read 的中位数变化在 3% 保护线内。

## 决定与下一问题

该修改删除每条脏行一个串行 RTT，同时保留单一 CXL data path 和 fence ordering，接受为新基线。

下一瓶颈在读取控制面：每 rank 只有 16 次 47,008 B read，却产生约 199–200 次 range-acquire RPC，
其中约 10 s 是 acquire 等待。下一轮将一个应用读涉及的 immutable range grants 合并为一次控制 RPC；
payload 仍直接从 DAX 读取，extent lifetime 和 close-time release 数量不变。
