# I29：共享页升级错误撤销映射

## 现象

2026-08-16 的 `10 client + 1 server` tiny 实测已进入完整 IO500 流程，但在
`ior-hard-read` 阶段失败：

- QEMU 报告两次 `invalid or unreserved CXLMemSim v2 grant`；
- `legofs-storage` 随后发生 guest load fault；
- 各 rank 的 47008 B `read()` 返回 `EIO`，MPI 以 255 退出；
- CXLMemSim 没有 timeout、protocol error 或 delivery failure；全场恰有一次
  `UPGRADE`。

## 根因

共享页已有 `S` grant 时，`S -> M` 只应升级现有 cache entry。客户端却把它按
首次 `GETS/GETM` 安装处理，再次查找只用于新 grant 的 pending mapping。现有
mapping 已在 cache entry 中，因此合法的升级响应被误判为未预留，连接被关闭。

## 修改

- `UPGRADE` 直接验证并更新现有 cache entry，复用其中的 shared mapping；
- pending mapping 只供首次 `GETS/GETM` 安装使用；
- 共享页单测显式执行 `GETS -> UPGRADE -> M`，随后继续覆盖 BI、重新获取、
  page PUTM、FENCE 和注销。

## 验证

- 本地 QEMU cache tests：14/14；Type-3 tests：5/5；
- `giga2:~/legofs` 同一构建：14/14、5/5；
- 10c1s tiny 完整通过：MPI rc=0、580 条 writer-persisted ordering proofs、25,297 次
  shared-write grant、582 次 persistence fence；protocol error、timeout、delivery failure 和残留进程
  均为 0。结果位于 `target/results/legofs-io500/tiny/result.json`。
