# I15：10-client、1/2-server IO500 拓扑实测

状态：`ACCEPTED`（程序路径与生命周期门禁）；IO500 分数为预期 `INVALID`
日期：2026-08-15

## 配置

- 单机 x86-64 file-backed，8 个逻辑 CPU，10 个 MPI rank；
- 10C1S 与 10C2S 顺序运行，整套各限时 300 秒；
- IO500 ISC26 extended，22 个 phase，开发配置 stonewall=1 秒；
- 每 server 2 GiB data pool，write arena=4 slots/client，read cache=2048；
- 普通 payload 全部走 DAX，TCP 只承载控制信息。

runner 原来只允许 1/2 rank，且 syscall disposition 聚合硬编码 rank 0/1。本轮将 rank 数改为
1--256 的显式范围并按实际 rank 动态建表；10-rank 单元测试覆盖该路径。

## 首次失败与处理

`I115-io500-10c1s-300s-r1-bundle` 使用原默认 32 arena slots/client，在
`ior-hard-write` 开始时 ENOSPC：已有 1,362,698,240 B payload persistent，arena 又持有大量尚未使用
的预取 extent，最终 2,141,192,192 B backend allocation 中有 1,284 个未完成 mapping。IO500 因此
abort；后续“无 direct read”只是次生校验错误。

两组正式对比都改为 4 slots/client。它不改变 DAX、COW、persist-before-publish 或回收语义，只降低
per-client 预取占用。长期修复应是 per-server 容量预算、空闲 arena 主动归还和小批量退避，不能让
`clients × size classes × fixed slots` 无界增长。

## 结果

| 指标 | 10C1S | 10C2S | 2S 相对 1S |
|---|---:|---:|---:|
| IO500 SCORE | 0.416571 | 0.408396 | -2.0% |
| BW | 0.145819 | 0.172702 | +18.4% |
| MD | 1.190044 | 0.965751 | -18.8% |
| SCOREX | 0.312124 | 0.301866 | -3.3% |
| runner wall time | 58.6 s | 62.0 s | +5.8% |
| final allocated bytes | 1,155,727,360 | 1,240,567,808 | +7.3% |
| aggregate client RPC wait | 183.263 s | 203.011 s | +10.8% |
| metadata RPC wait | 15.124 s | 27.895 s | +84.4% |
| data RPC wait | 168.139 s | 175.116 s | +4.1% |

RPC wait 是 10 个 rank/线程的累计等待，不是 wall time。

| phase | 10C1S | 10C2S | 2S 相对 1S |
|---|---:|---:|---:|
| ior-easy-write | 0.086596 | 0.073071 | -15.6% |
| ior-rnd4K-write | 0.000947 | 0.001138 | +20.2% |
| mdtest-easy-write | 0.106905 | 0.072918 | -31.8% |
| ior-rnd1MB-write | 0.080573 | 0.100212 | +24.4% |
| mdworkbench-create | 0.148789 | 0.119137 | -19.9% |
| find-easy | 5.749717 | 2.885528 | -49.8% |
| ior-hard-write | 0.004627 | 0.006430 | +39.0% |
| mdtest-hard-write | 0.018690 | 0.020556 | +10.0% |
| find | 8.763563 | 7.803438 | -11.0% |
| ior-rnd4K-read | 0.020169 | 0.028689 | +42.2% |
| ior-rnd1MB-read | 2.951516 | 2.951376 | -0.0% |
| find-hard | 1.312285 | 1.072981 | -18.2% |
| mdworkbench-bench | 0.217886 | 0.189253 | -13.1% |
| ior-easy-read | 2.985796 | 3.134991 | +5.0% |
| mdtest-easy-stat | 25.364539 | 15.448139 | -39.1% |
| ior-hard-read | 0.377946 | 0.603913 | +59.8% |
| mdtest-hard-stat | 27.784514 | 11.818270 | -57.5% |
| mdworkbench-delete | 0.566879 | 0.317557 | -44.0% |
| mdtest-easy-delete | 0.829152 | 0.623246 | -24.8% |
| mdtest-hard-read | 0.716447 | 1.930416 | +169.4% |
| mdtest-hard-delete | 0.548749 | 0.294519 | -46.3% |
| ior-rnd4K-easy-read | 3.001316 | 3.122908 | +4.1% |

IOR 项单位是 GiB/s；MDTest、find 和 mdworkbench 项单位是 kIOPS。

## 正确性与路径门禁

两轮均满足：

- 10/10 rank 有独立、非空 syscall census，22 个 phase 全部执行；
- `forbidden_legofs_forward=0`；
- Blob/staging/legacy payload operation 和 payload checksum scan 均为 0；
- data persist -> state persist -> publication 顺序仍由 lifecycle verifier 检查；
- final pending operation、pending arena slot、quarantine、direct mapping 均为 0；
- read lease 全部 release，retired extent 全部进入可重用状态；
- IO500 data hash 正确，无新增 RAS/EDAC，server/MPI/IO500 无残留进程。

10C2S 两个 server 都有真实活动，但分布不均：direct write bytes 为 280,057,893 / 721,596,237，
direct read bytes 为 731,484,160 / 978,202,624。当前 pathname-only placement 会把一个文件全部放到一个
server；它没有让 IOR-hard 的同一 shared file 按 logical range 横跨两个 server。

## 判断

第二个 server 已让 random 4K write/read、random 1 MiB write、IOR-hard write/read 等数据项改善，因而
BW 子分提高 18.4%。但 namespace/metadata 没有分片，metadata lookup 平均等待由 4.20 ms 增到 8.55 ms；
两个 server 加 10 clients 又在 8 核机器上竞争 CPU，MD 子分下降 18.8%，总分没有提升。

因此下一步优先级不应是增加更多 server，而是：

1. 对 arena 做容量预算、空闲归还与退避，消除 10-client 下的静态预取放大；
2. 将 shared-file logical range 与 backing extent/placement 分离，使 IOR-hard 真正跨 server；
3. 对 directory/inode/allocation 做语义分片，压低 metadata lookup 和 create/stat/delete 串行等待；
4. 在相同物理资源上做至少三次、至少 30 秒有效 profile，再决定性能收益。

本轮结果目录：

- `.cxl-bi-runs/I117-io500-10c1s-arena4-300s-r1-bundle/result.json`
- `.cxl-bi-runs/I118-io500-10c2s-arena4-300s-r1-bundle/result.json`

stonewall=1 秒且 find predicate 没有命中，所以这些结果用于程序路径、问题定位和方向性对比，不是正式
IO500 submission，也不足以单样本声称稳定扩展。
