# I09：IO500 `sync(2)` 不能落到宿主内核

## 现象

首轮两 rank IO500 已完成全部 phase，但 runner 拒绝结果。四个 rank/process summary 都记录：

```text
syscall=sync handled=0 forbidden_legofs_forward=1
```

IO500 的 MDTest `-Y` 会在 timed phase 内调用 `sync(2)`。该调用没有 fd/path，旧 dispatcher 虽把它
识别成 LegoFS durability boundary，却只能返回 `ForwardToKernel`；因此 guest 内核被同步，LegoFS 没有
参与。

## 处理

- lifecycle 模式显式处理 `sync` 与 LegoFS fd 上的 `syncfs`；
- lifecycle payload 的 `persist -> durable commit -> publish` 已在每个已完成 write 中成立；namespace
  WAL 也在 mutation 返回前 fsync，因此当前 durable-write profile 不需要重复刷新数据；
- `sync` 对每个 server 执行 authoritative lifecycle audit，作为 completion fence；存在 pending operation
  或 server 不可达时返回错误；
- legacy 模式仍返回 `ENOTSUP`，不会静默转发。

这只是当前 durable-write profile 的正确实现，不替代后续 `V/D` 分离。普通 write 改成
visible-success 后，`sync/fsync/close` 必须捕获目标 visible sequence 并等待 durable prefix 越过目标。

## 结果

I09-v3 中 `sync_ops=8`、`forbidden_legofs_forward=0`，IO500 program path、direct read/write、trace、pool
quiescence 和 verifier 的预期 INVALID 诊断全部通过；无残留 server、IO500 或 MPI 进程。
