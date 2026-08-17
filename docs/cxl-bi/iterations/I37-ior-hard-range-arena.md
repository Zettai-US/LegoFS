# I37：IOR-hard range 与 arena refill

状态：`ACCEPTED`
日期：2026-08-17

## 假设

LegoFS 的 owner-private 16 KiB extent 已隔离 IOR-hard 的 logical interleaved writers，因此 64 KiB CXL
permission range 不会制造 payload false sharing。把 medium-range refill 从 32 增至 64 slots 会删除一次
同步 grant RTT；用总字节上限保护 large extent，避免 IOR-easy speculative reservation 翻倍。

## 修改

- 默认 arena slots：`32 -> 64`；
- 实际 refill 增加 `32 MiB / slot_length` 上限，最少一个 slot；
- 不改变 16 KiB semantic range、64 KiB hardware grant、DAX payload、commit/publish 次序、read path、
  server placement 或 failure model；
- 拒绝把 slot 消费顺序改成 physical-address FIFO：实测 hard 1C read 从约 0.054 s 稳定退化到约
  0.088 s，且增加 first-range dirty BI，已恢复原 LIFO。
- 拒绝无 byte cap 的 64 slots：easy 10C2S write/read 分别退化约 10.2%/15.4%，并增加多 server
  state；最终候选保持 1 MiB extent 的有效 refill 为 32。

## 结果与 gate

完整数据、配置和组件归因见
[`../../perf/ior-hard-range-and-arena.md`](../../perf/ior-hard-range-and-arena.md)。摘要：

- 32 -> 64 slots 后，1C1S/2C1S hard write 中位时间降低 27.0%/16.7%；五拓扑 write 均未退化；
- arena acquire RPC 从 `2/4/6/20/26` 降至 `1/2/4/10/20`；
- final 五拓扑均通过 verifier、syscall fail-closed、coherence/persistency counters 和 cleanup gate；
- 64 KiB grant 下没有 per-record/per-cacheline invalidation storm，payload TCP/Blob/checksum 为零；
- large-extent easy 保护性 gate 保持 32-slot 行为；一次 QEMU block-graph SIGSEGV 后，同一 binary 的
  10C2S 连续三轮通过。该平台问题不被重试吞掉，另行跟踪。

## 新问题与下一轮

`lifecycle_operation_id_grant_rpcs` 仍为每 rank/server 一次，而 arena acquire 已经给每个 slot 分配 durable
唯一 op-id；commit 又把 arena operation 标 stale 并建立第二个 final operation。这是重复 identity、重复
state 和串行 TCP RTT。

I38 复用 arena op-id 作为 final write op-id。预期：owner-arena 正常路径 op-id grant RPC 归零，commit
仍是唯一 publish point，crash 前保留 pending arena identity，durable commit 后同一 identity 成为 final
success，reply loss 重试返回相同结果。若需要额外 fallback 状态或改变 read/placement，本轮拆分而不合入。
