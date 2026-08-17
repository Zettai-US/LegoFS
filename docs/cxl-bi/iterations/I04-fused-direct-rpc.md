# I04：合并 direct-write 控制 RPC

状态：`REJECTED`
日期：2026-08-15
对应问题：P02

## 结论

候选把 production direct write 的七个阶段式 RPC 合成两个网络往返：

```text
prepare_direct_write = reserve + prepare + grant
finish_direct_write  = store + persist + commit + publish
```

服务端内部仍执行原状态机、六次 durable state replacement、相同 trace、BI acquire、persist、commit、
publish 和 lost-reply status replay；带 failpoint 的运行继续使用阶段式 oracle。因此该轮只改变 RPC
往返数，不改变持久化边界。

三次 1C1S 均通过完整 coherence/persistency gate，但 write 中位数没有改善：

| 指标 | I03 基线 | I04 三次 | I04 中位数 | 变化 |
|---|---:|---:|---:|---:|
| 64 KiB write | 3.734454 s | 3.774609 / 3.633319 / 3.736806 s | 3.736806 s | +0.06% |
| 64 KiB read | 0.442218 s | 0.444810 / 0.459206 / 0.420426 s | 0.444810 s | +0.59% |

结果：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs/
  20260814T203026.297518Z-705402/result.json
  20260814T203110.036713Z-705592/result.json
  20260814T203205.587642Z-705818/result.json
```

每次仍有 0 payload checksum、65,536 B/1 op coherent acquire、1,024 条精确 dirty line、严格
unmap/ACK/completion/store-success 顺序，无 fallback、BI error、pending state 或残留进程。

## 决定

主指标没有达到 5% 接受门槛，候选代码已从生产路径删除，不推进 2C1S。实验说明当前耗时不是七次
guest TCP 往返主导，而是被每个 transition 的全状态 `atomic_write + file fsync + rename + parent fsync`、
同步 trace fsync 和 1 MiB prepare/COW 主导。

下一轮不继续增加 RPC variant；应直接把 lifecycle durable state 改为一个真正的 append-only commit
log/单 commit point，并保留旧阶段式状态机作为 crash oracle。只有 durable transition 数先下降后，
batched SQ/CQ 或 fused RPC 才可能成为可测的下一层收益。
