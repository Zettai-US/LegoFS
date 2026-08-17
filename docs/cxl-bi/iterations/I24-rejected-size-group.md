# I24：close size-group（拒绝）

状态：`REJECTED`
日期：2026-08-16

## 假设

I23 的 10 个 writer 在 data shards durable 后分别更新同一 home inode size。候选方案在 server 端等待
1 ms，按 inode 取最大 high-watermark，并用一个 lifecycle frame 持久化；metadata map 只做可恢复投影。

## 验证

单元测试证明并发 high-watermark 取最大值、共享一个 barrier、restart 后恢复且不追加 metadata WAL；
workspace 309 个非忽略测试及远端 RISC-V 全量构建通过。随后在相同 10-client/2-server hard-smoke
配置运行三次：

| 指标 | I23 中位数 | I24 三次（中位数） | 变化 |
|---|---:|---:|---:|
| write time | 8.4734 s | 8.6705 / 8.7146 / 8.2666 s（8.6705） | +2.33% |
| write GiB/s | .000839 | .000820 / .000816 / .000861（.000820） | -2.26% |
| read time | 2.4917 s | 2.4200 / 2.4936 / 2.5320 s（2.4936） | +0.08% |
| read GiB/s | .003029 | .003088 / .003008 / .002950（.003008） | -0.69% |

三轮 verifier 均通过；同一文件仍精确分到 server0/server1=`274/345` items、
`3,326,976/4,194,304` bytes，Blob=0，无残留状态或进程。结果位于：

```text
/root/legofs/platform/CXLMemSim-riscv/target/results/legofs-io500/
  hard-smoke-i24-size-group-10c2s-run1..3/result.json
```

## 结论

请求抵达并不同步，1 ms 等待只让 home server 的 state-log barriers 从 I23 的 49 降到 47–48；10 次
metadata-update 累计延迟中位数仅从 6.176 s 降到 6.162 s，却增加调度与尾延迟。候选没有实际收益，
已从本地与 `giga2:/root/legofs` 源码撤销，I23 继续作为接受基线。

P22 仍开放。下一方案不再加定时聚合层；应从 close 的语义提交结构本身消除重复 home RPC，例如让
home-shard data commit 同时携带单调 EOF，或使用无需等待窗口的持久化 max/reduction。任何方案仍须
保持 `all data shards durable -> home EOF durable/published -> close success`。
