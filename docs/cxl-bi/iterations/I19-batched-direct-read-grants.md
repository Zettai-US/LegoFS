# I19：按 POSIX read 合并 DAX 读取授权

状态：`ACCEPTED`
日期：2026-08-16

## 问题

I18 后，IOR-hard 每个 rank 只有 16 次 47,008 B `read()`，却因 4 KiB extent 产生 199/200 次
`direct_read_acquire` TCP RPC。每 rank 的授权等待约 9.74–10.56 s，读阶段中位数为 12.647 s。
payload 已经直接从 DAX 读取，瓶颈不是数据复制，而是把一次文件系统操作拆成了约 12.5 次串行控制
往返。

## 修改

- 新增一次最多 4,096 个唯一 logical range 的批量 read-grant RPC；
- client 按一次普通 POSIX `read()` 覆盖的 canonical ranges 发起批量授权，然后沿用原 DAX 映射和复制
  路径；
- server 在同一 lifecycle 临界区内验证文件、published immutable extent、mapping、publication descriptor
  和全部 range，连续分配 lease ID，完成 descriptor arm 后再统一注册 leases；
- hole 仍返回 `None`，错误仍 fail closed；client 若无法建立任一精确只读映射，会撤销本批已建立映射并
  批量释放 grants；
- close 仍按 server 批量释放每个 range lease，extent 数量、粒度和回收条件不变。

这不是预读策略，也不识别 IOR record 大小。批处理边界就是一次应用 `read()`，因此适用于任意跨多个
extent 的普通读取。payload 始终走 CXL/DAX，没有新增 Blob、staging 或 TCP payload 路径。

读取授权不创建 durability boundary。线性化点仍是 lifecycle store 中验证 publication generation 并注册
全部 lease 的临界区；成功返回保证本批 grant 属于同一已发布状态，writer/reclaimer 必须等待这些 lease
释放。批量接口没有引入新的协议状态。

## 验证

唯一源码、构建和运行工作树是 `giga2:/root/legofs`；平台位于
`/root/legofs/platform/CXLMemSim-riscv`。旧 `/root/io500-legofs-cxlmemsim` 未参与源码、构建或运行。

- `badfs-client`：41 个测试通过，2 个显式 ignored；
- `badfs-common`：202/202 通过，新增 present/hole、连续 lease ID、批量释放、重复 range 拒绝测试；
- `badfs-server`：38/38 通过；multiclient history 3/3、process crash 2/2、retired lifecycle 2/2 通过；
- remote 完整 RISC-V guest/platform build 成功；
- 三次 10-client QEMU + MPI + CXLMemSim SSD-stream + BI E2E 均 `status=passed`；
- 三次 verifier 均通过数据完整性；固定 160-record smoke 因不足官方 stonewall 按预期标为 `INVALID`，
  不作为正式 IO500 score；
- 每次 forbidden BadFS forward、Blob/staging/legacy payload、checksum scan、timeout、protocol error、
  delivery failure 和 server-copy failure均为 0；
- 每次结束后 active read lease、pending operation、quarantine、active binding 和残留进程均为 0。

## 前后性能

基线：`hard-smoke-fixed-page-direct-publish-zicbom-pipelined4-run1..run3`。candidate：
`hard-smoke-batched-read-grants-run1..run3`。

| 指标 | I18 三次 | I18 中位数 | candidate 三次 | candidate 中位数 | 变化 |
|---|---:|---:|---:|---:|---:|
| IOR-hard read time | 13.286 / 12.647 / 12.433 s | 12.647 s | 4.451 / 4.276 / 4.586 s | 4.451 s | -64.80% |
| IOR-hard read | 0.000534 / 0.000561 / 0.000572 GiB/s | 0.000561 | 0.001643 / 0.001704 / 0.001582 | 0.001643 | +192.87% |
| acquire RPC，总计 | 1,995 / 1,995 / 1,995 | 1,995 | 160 / 160 / 160 | 160 | -91.98% |
| acquire wait，10 ranks 累计 | 102.462 / 99.922 / 100.012 s | 100.012 s | 31.758 / 30.013 / 31.276 s | 31.276 s | -68.73% |
| IOR-hard write time | 12.470 / 12.251 / 12.421 s | 12.421 s | 12.184 / 12.231 / 12.507 s | 12.231 s | -1.53% |
| IOR-hard write | 0.000569 / 0.000578 / 0.000575 GiB/s | 0.000575 | 0.000582 / 0.000579 / 0.000566 | 0.000579 | +0.70% |

每次运行都保持 160 次 POSIX read、1,995 个 DAX data map、1,995 个 range lease/release、
8,171,520 个 direct-read bytes，以及 `GETM=238693`、`GETS=119595`、`PUTM=221176`。因此收益只来自
删除不必要的串行控制 RTT，没有少读数据、放大授权范围或绕过 coherence/persistency 工作。

## 决定与下一问题

该修改把 range-grant 的 wire boundary 提升到文件系统 `read()` boundary，状态更少且语义不变，接受为
新基线。

剩余主要成本仍是每 rank 16 次 read RPC 的约 3.0–3.3 s 等待，以及 199/200 个 range lease 和 DAX
mapping。下一轮不应针对 IOR stride 做预读；应评估以 immutable file generation 为单位的一次 read
snapshot lease，让 client 从共享的只读 extent descriptor table 本地解析所需 range。这样可同时删除
逐 read RTT 和逐 range 生命周期状态，但必须先证明 write publish、truncate/unlink、owner 原地更新与
extent reclaim 都会在 generation 变化前正确 revoke/drain snapshot lease。
