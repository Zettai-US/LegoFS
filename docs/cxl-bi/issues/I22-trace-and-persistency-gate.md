# I22 问题记录：trace 放大与错误的 BI 必选 gate

日期：2026-08-16

## 现象

首次 10c2s tiny 在约 160 秒内生成约 1.6 GiB 结果，其中 coherence trace 超过 1.3 GiB；运行速度由
证据输出而非文件系统决定。压缩 trace 后，旧 checker 又因为 `SNP_DATA_INV=0` 拒绝一个数据校验已通过
的 owner-write 结果。

## 根因

1. runner 用 `/dev/null` 表示“不保存 trace”，但模型仍为每条 cacheline 事件构造 JSON、取得 mutex、
   write 并 flush；丢弃输出没有消除观测成本。
2. 旧 gate 假定每次 direct write 都必须发生 back invalidation。当前 owner path 已在 client unmap 前
   完成 DAX `persist_all` 和 provider fence，并以 `writer_persisted=true` 提交；server 不再需要重新
   acquire dirty ownership。强制 `SNP_DATA_INV` 会恢复一轮没有语义作用的通信。

## 解决

- CXL trace 使用显式 `counters-only | ordering-proof | full`；counters-only 在格式化和锁之前返回；
- lifecycle trace 使用 `off | ordering | full`，未知值启动失败；
- client direct trace 增加 `persisted` 事件，server commit 标记实际采用
  `writer_persisted` 或 `dirty_range_ownership`；
- checker 根据真实协议分支验证：
  - writer-persisted：`persisted < store begin < store success`，并要求 provider `PUTM` 与 fence 非零；
  - dirty handoff：`unmap < SNP_DATA_INV < dirty ACK < completion < success`；
- 两条分支都继续要求 exact op/range/generation/mapping 关联、IO500 数据校验、零 fallback/error 和终态
  清空；没有放宽 correctness gate。

## 结果

最终 10c2s tiny 为 203 条 exact writer-persisted proof，`PUTM=4,487,988`、fence=254、协议错误为 0，
结果目录约 5.6 MiB。被中断的大 trace 运行不进入性能样本。

后续原则：性能运行只开 O(1) counters；ordering proof 只记录判定顺序所需事件；full trace 仅用于定位
已经发生的协议错误，不能作为默认 benchmark 配置。
