# I35：拒绝延迟批量释放 read snapshot

状态：`REJECTED_AND_REVERTED`
日期：2026-08-16

## 假设与修改

I34 每轮有 1,280 次同步 snapshot release RPC，因此尝试在 client 完成本地 unmap 后暂存 release，按
64 个 lifetime 合并成一个控制 RPC。server 在收到精确 acknowledgement 前继续 pin generation；批量接口
保留 owner、range、completion 与幂等重放校验。

## 实测

固定 10-client、1-server `metadata-smoke`，payload 始终走 DAX，Blob read/write 为 0。

| 指标 | I34 | I35 样本 1 | 结果 |
|---|---:|---:|---:|
| MDTest-hard read | 18.3580 s（3 次中位数） | 18.5199 s | +0.88% |
| snapshot release RPC | 1,280 | 20 | -98.44% |
| snapshot release lifetime | 1,280 | 1,280 | 相同 |
| release RPC 累计等待 | 约 44.9–46.1 s | 1.043 s | 大幅下降但不在 wall-time 关键路径 |
| metadata lookup 累计等待 | 26.8–30.7 s | 62.7 s | 明显恶化 |
| snapshot acquire 累计等待 | 54.0–59.5 s | 71.7 s | 明显恶化 |

样本 2 在运行中失败：client 5 报告 `invalid or unreserved CXLMemSim v2 grant` 后发生 load fault；server
随后对同一地址的两个请求返回 `status=8`，每次相隔约 30 秒，`badfs-storage` 最终 load fault。MPI 以
signal 11 结束，CXLMemSim 记录 3 次 timeout 和 1 次 partial ACK。它不能作为有效性能样本。

证据仅保存在新工作区：

- `giga2:/root/legofs/platform/CXLMemSim-riscv/target/results/legofs-io500/metadata-smoke-batched-release-s1`
- `giga2:/root/legofs/platform/CXLMemSim-riscv/target/results/legofs-io500/metadata-smoke-batched-release-s2-failed`

## 判断

减少 RPC 数不等于缩短关键路径：旧的同步 release 与后续工作自然形成 backpressure，累计等待可以跨 rank
重叠；延迟后集中释放反而改变 server/CXL grant 生命周期和请求调度。当前证据不能单独证明故障只由 batching
造成，但已经同时证明该方案没有 wall-time 收益且扩大了失效窗口，因此不值得保留或继续调参。

已删除 batch RPC、pending queue、强制 flush 与附加 telemetry，恢复 I34 的“本地 unmap 后同步、精确、幂等
release”。未撤销 I34 的 metadata+snapshot 合并。

## 验证

- `cargo test --workspace`：通过；client 44/44（另 2 ignored）、common 213/213、server 38/38，集成与
  crash 测试全部通过。
- `uv run python -m unittest scripts.tests.test_lifecycle_io500_runner`：32/32 通过。
- `cargo fmt --all -- --check` 与 `git diff --check`：通过。
