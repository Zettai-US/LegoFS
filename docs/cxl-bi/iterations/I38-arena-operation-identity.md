# I38：arena operation identity 直接提交

状态：`ACCEPTED`
日期：2026-08-17

## 问题

arena acquire 已持久化 slot op-id，旧实现却在 final write 前再申请 op-id，并把原 identity 标 stale。
这是同一 write 的双重 identity、一次额外串行 TCP RTT 和重复 durable operation state。

## 修改

- client 直接以 arena lease op-id 构造 final request；
- server 将 pending arena identity 原子推进为 committed final success；
- commit 仍负责 payload persist、metadata commit、publication 和 replay result；
- 不改变 DAX payload、extent/range、read、placement 和 failure model。

## 结果

1C1S、2C1S、2C2S、10C1S、10C2S 各三轮 post-fix hard-smoke 全部通过。op-id grant RPC 为
`0/0/0/0/0`，arena acquire/commit 均为 `1/2/4/10/20`；write 中位时间相对 I37 final 分别变化
`-0.7%/-2.8%/-4.8%/-6.0%/-1.5%`。state append 从 `5/8/20/34/72` 降为
`4/7/15/24/52`，payload 与 allocation 计数不变。

完整数据与 gate 见
[`../../perf/ior-hard-arena-opid.md`](../../perf/ior-hard-arena-opid.md)。压力测试中暴露的 QEMU
cross-thread TLB race 独立记为 I39，不归因给 LegoFS op-id 修改。

## 决定

接受。下一项必须由剩余 component timing 决定；不为已删除的 RPC再增加缓存或兼容分支。
