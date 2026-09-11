# LegoFS Active CQ Progress Design

状态：已实现并拒绝（2C1S tiny throughput 退化 11.1%）

日期：2026-08-31

## 目标与证据

`cursor-v1-pair-p1-legacy-2c1s-tiny` 的 2,873 个请求累计消耗：

- client CQ wait 396.487 s，约 138.0 ms/request；
- authority queue/backend/CQ publish 合计 80.383 s，约 28.0 ms/request；
- client 每个 completion 平均 poll 约 110 次。

当前 client 在第 64 次空 poll 后，每次空 poll 都进入 10 us timer sleep。QEMU/TCG 下 guest timer
唤醒远大于名义 10 us；真实硬件上，这也把一个已经 outstanding 的请求交给 timer，而不是 serving
progress。SPSC owned-cursor 已删除全部 self-cursor shared reread，但总 scored-phase 只改善 0.18%，
因此 cursor cache 不是当前主瓶颈。

本轮只改变“请求已经发布、正在等待 CQE”时的本地调度：短暂 spin 后执行 cooperative yield，保持
lane/request 所有权并立即重新参加 progress；不使用 timeout，不回收 lane，不改变 SQ/CQ、opcode、
persistence、namespace 或硬件模型。

## 候选比较

1. 缩短 timer：仍依赖 timer granularity，拒绝。
2. 无限 busy-spin：可能饿死同进程 runtime 工作和多 authority，拒绝。
3. bounded spin + cooperative yield：改动最小，没有 timer，采用。
4. 独立 progress thread + futex/oneshot：是多 outstanding/多 authority 的产品终态；若方案 3 证明
   progress scheduling 的收益，再以独立 vertical slice 实现，避免本轮先引入线程生命周期复杂度。

## 不变量

- 一个 call 从 submit 到匹配 CQE 期间持续持有 call gate；`request_id`、`op_id` 和 absolute sequence
  校验不变。
- yield 不是 timeout 或 cancellation；不得推进 cursor、伪造完成、返回 EAGAIN 或释放 slot。
- 每次空 poll、spin、yield/timer sleep 都只写 process-local DRAM counter。
- 临时 A/B selector 由同一 guest boot contract 同时传给所有 ranks；非法值 fail closed。
- accepted implementation 最终删除 timer-sleep selector，只留下 timer-free active progress。

## 验收

同一 payload 交错运行至少五组 `timer_sleep/cooperative_yield` 2C1S tiny Off pairs：primary 是全部
scored phase elapsed 之和的倒数（同固定工作量 throughput）；同时报告每个 IO500 phase 的 GiB/s、
kIOPS 和 elapsed。要求 primary improvement `> max(20%, 2*rMAD)`，任一受保护长阶段 median regression
不超过 3%，verifier/CXL-only/shared sequence/durability 全部通过。

若未达门槛，删除本候选并直接进入 command-count reduction：优先合并 read-only open 的 metadata、
OFD pin 与 snapshot acquisition，并批量释放 close/OFD；不得再微调 poll 数值。
