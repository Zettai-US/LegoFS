# I23 问题记录：跨 server data shard 的身份与生命周期

## 现象

同一 inode 按 range 分布后，non-home server 没有本地 namespace inode。若复用普通 inode number，
会与该 server 自己的 inode 冲突；若 startup reconcile 把它当 orphan，又会在重启时删除仍被 home
引用的数据。

## 处理

- 使用带标记的 `(home server, inode)` shard ID，与普通 inode 和 arena ID 隔离；
- lazy `ensure` 只创建 lifecycle data identity，不创建 namespace replica；
- local namespace reconcile 明确保留 marked shard；
- final unlink 由 home 成功删除 namespace/data 后，向 peers 发送幂等 shard unlink；
- client cache 以 `(data server, shard ID)` 为 key，logical close/unlink 再映射回 home identity。

## 验证

- restart + empty local namespace reconcile 后 shard 与 payload 仍存在；
- 显式 shard unlink 后再次 restart 仍为不存在；
- 2 MiB+ 文件跨两 server 精确读回，最终两边 published ranges 都为 0；
- 10c2s IO500 hard/tiny verifier 通过，双 server 均有非零 DAX data，Blob 为 0。

## 未关闭

home unlink durable、peer cleanup 未完成时 crash 会造成容量泄漏。后续用 home durable tombstone 加
peer orphan sweep 修复；不能在 reconcile 中根据“本地没有 namespace”直接删除 shard。striped
truncate 同样等待 file data epoch 后再开放，当前 fail before mutation。
