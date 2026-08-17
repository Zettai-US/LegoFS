# I33：create 回复直接携带已提交 inode

状态：`ACCEPTED`
日期：2026-08-16

## 问题与修改

成功的 `open(O_CREAT)` 已由 server 分配 inode 并持久提交 namespace record，但旧回复只有 `()`；client
随后又发一次 metadata lookup 才能建立 fd identity。每个新文件因此多一次串行 TCP RTT。

`create_metadata` 现在返回 committed `Metadata`，成功路径直接建立 fd identity。只有并发 create 返回
`EEXIST` 时才重新 lookup；`O_EXCL` 仍按 POSIX 返回 `EEXIST`。这没有增加缓存状态，也没有改变 create 的
durability cut。

## 固定 metadata-smoke

10 client、1 server、每 rank 128 个 easy 文件和 128 个 3901 B hard 文件：

| 指标 | 前测 | 后测三次 | 后测中位数 | 变化 |
|---|---:|---:|---:|---:|
| MDTest-easy write | 3.5345 s | 2.8765/2.8450/2.8425 s | 2.8450 s | -19.51% |
| easy write kIOPS | .563729 | .808006/.816542/.817560 | .816542 | +44.85% |
| MDTest-hard write | 8.3260 s | 7.1531/7.0731/6.9859 s | 7.0731 s | -15.05% |
| hard write kIOPS | .180226 | .216071/.218875/.223332 | .218875 | +21.44% |
| MDTest-hard read | 19.2487 s | 18.4214/18.7268/18.4159 s | 18.4214 s | -4.30% |

全局 lifecycle metadata lookup 从 6,428 降至 3,868，精确删除 2,560 次成功 create 后的 readback；累计
lookup wait 从 49.879689 s 降到约 29 s。server payload persist/COW 仍为 0。

## 验证

- grouped create 测试证明每个回复携带不同且非零的 committed inode；create-open 测试证明成功路径只有
  一次 namespace RPC；
- workspace 全套测试与三次 E2E 通过；
- 数据 verifier、persist-before-publish、BI、无 Blob payload、fail-closed intercept 和清理检查不变。
