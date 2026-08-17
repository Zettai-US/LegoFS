# I10：小 range 不应支付 direct mapping 与重复确认 RTT

状态：历史方案；small Blob data path 已被 I14 的统一 DAX 方案取代
日期：2026-08-15

本文件保留 I13 当时的假设、实现和测量，不再描述当前生产路径。当前裁决见
[`../iterations/I14-unified-dax-arena-reclaim-multiserver.md`](../iterations/I14-unified-dax-arena-reclaim-multiserver.md)。

## 现象

IO500 的 4 KiB random I/O 和 3,901 B MDTest hard 文件原来走与大 extent 相同的 direct-final 路径：
两次控制 RPC、一次 writable mapping、COW、persist/publish；`close()` 随后又用只读
`lifecycle_file_info` 确认已经完成的 durability。小数据本身很少，TCP 往返和 mapping 成为主要成本。

同时，所有曾映射 extent 都被永久禁止软件复用。这对无法证明 hardware revoke 的 mapping 是正确的，
但把从未映射、始终由 server 搬运的 4 KiB Blob 也放进同一终态没有必要。

## 修改

- 文件第一次数据 I/O 固定 semantic range class：不超过 4 KiB 使用 4 KiB，4--64 KiB 使用
  512 KiB，更大使用 1 MiB；同一文件之后不改变粒度。
- 不超过 4 KiB 且未要求 direct 的 write 使用一次 `lifecycle_write_blob_atomic` RPC。server 在
  unpublished candidate 上完成 reserve/prepare/store/payload persist/commit/publish；只有最终
  publish state 是外部 durable cut，仍严格 data-persist-before-publish。
- 该 Blob 路径不扫描 payload checksum；IO500 数据 oracle、WAL/frame integrity 和 lifecycle ordering
  继续独立验证。
- 4 KiB read 使用一次 Blob RPC，避免 acquire/map/release。大 range 继续使用 direct mapping 和
  coherent publication cache。
- 被替换或 unlink 的 extent 仅在 `direct_mapped=false`、无 owner/lease/publication 且不超过 4 KiB 时
  进入 Free。复用前整段清零；重启可释放其 backend orphan，但保留 durable Free generation。
- lifecycle `close()` 删除只读确认 RPC。payload publish 与 dirty-size WAL update 已经 durable；旧
  legacy 路径仍执行其真正的 fsync。显式 `fsync()` 的 metadata readback 保留，因为跨 writer size
  coherence 测试证明它不是重复确认。

## 正确性边界

允许原地修改的对象仍只有 unpublished/private candidate，或尚未发布且已经清零的 free allocation。
`owner == current client` 本身不足以允许修改 published extent：还必须证明没有旧 reader/PTE、完成 BI
revoke，并为 crash 中途写提供 redo/undo 或原子 commit。当前实现没有这些证明，所以 mapped
generation 继续 fail closed，不复用也不原地覆盖。

重启测试验证：旧 small Blob 成为 Free 后关闭并重新打开 store，局部写 100--103 B；其余 4 KiB
全部为零，旧文件数据不可见，generation 单调增加，payload checksum counter 保持零。

## 结果与剩余问题

2C1S quick 的原始 direct 基线五次中位数为 0.136179；小 Blob 后为 0.142895（+4.9%）；再删除
close 确认 RTT 后为 0.151114（相对原始 +11.0%）。完整 find-valid 从 0.212745 提高到
0.219995（+3.4%），find 命中 10/2/2，运行均被本地严格验证器接受。1C1S 基本持平，说明收益主要
来自竞争与 TCP RTT，而非本地复制本身。

删除后的串行泄漏已关闭，但并发 live objects 仍各占一个 physical descriptor。完整 2C1S 结束时有
1,026 个 Free small generation 和 907 个 mapped retired extent，共 1,933/2,048 descriptors。不能用
提高上限掩盖这一结构问题；下一步应使用 segment-level physical descriptor + packed immutable small
objects，而不是 per-object physical extent。

完整过程和逐 phase 数据见
[`../iterations/I13-small-range-rpc-reuse-close.md`](../iterations/I13-small-range-rpc-reuse-close.md)。
