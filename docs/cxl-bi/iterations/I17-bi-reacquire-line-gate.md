# I17：BI 同行 reacquire 竞态修复

## 现象

giga2 的 strict `tiny`（10 client QEMU + 1 server QEMU）在共享控制行 `0x106c80` 上出现 3 次
`server_copy_failure`。client 1 和 7 随后得到 QEMU status 11、Linux load access fault，MPI 失败。

## 根因

holder reservation 在 MESI per-line transaction lock 之前建立。一个 clean holder 的 GETS reacquire
等待 owner upgrade 时，upgrade 的 invalidation 会删除该 holder；等待中的 GETS 之后提交，却已没有可
核销的 reservation，返回 `IoError`。错误映射为 DAX load fault。

## 修改

- 在 CXLMemSim server 增加按 line address 哈希的 operation gate；
- holder admission、reservation、MESI transaction、response publication 和 cleanup 对同一行串行；
- `SNOOP_ACK` 不进入该 gate，避免阻塞正在等待的 transaction；
- 不同行仍并行，wire protocol 与正常路径 RTT 不变；
- 新增精确回归：upgrade 等待 invalidation ACK 时并发 clean reacquire，ACK 后两者都必须成功且
  clean holder 必须存在。

## 验证

- 本地 CXLMemSim：23/23 tests passed；
- giga2 增量构建：23/23 tests passed；
- strict `tiny`：status `passed`，10/10 MPI rank，IO500 完整性校验通过；
- 严格 BI 顺序证据 65 条，均满足 `unmap < snoop < ACK < dirty completion < store success`；
- final stats：11 registrations，`server_copy_failures=0`、`timeouts=0`、`protocol_errors=0`、
  `delivery_failures=0`、`active_bindings=0`；
- lifecycle：pending operations、active read leases、quarantined extents 均为 0；807 个 extent 可复用；
- Blob/staging/legacy payload 均为 0，payload checksum scan 为 0，残留进程为 0。

结果：`platform/CXLMemSim-riscv/target/results/legofs-io500/tiny/result.json`（giga2）。tiny 使用 1 s
semantic-smoke 配置，所以官方 verifier 的 run-validity 是预期 INVALID；数据完整性 verdict 为 PASS。

## 后续性能判断

strict trace 约 4.6 GB，只用于正确性取证，不用于性能比较。tiny 聚合计数显示 30 次 arena commit
在服务端共耗时 63.17 s，其中 prepare 为 60.46 s（95.7%），payload persist 仅 2.6 ms、state persist
0.55 s。下一性能循环应针对逐 cacheline ownership handoff 和 materialization，而不是日志、checksum
或 NAND persist。
