# I09：真实 IO500 接口基线

状态：`ACCEPTED`（评测校准，不是正式 IO500 score）
日期：2026-08-15
对应问题：P11、P13、P17

## 目的

用 IO500 ISC26 v2 的实际可执行程序、两 MPI rank 和 POSIX intercept 路径建立本机 file-backed
基线。固定配置执行 13 个核心 phase：IOR easy/hard write/read、MDTest easy/hard
write/stat/read/delete、find 和 rnd4K easy read。

该配置使用一秒 stonewall，IO500 会正确标为 `INVALID`。它用于快速接口覆盖、相对性能和工作量计数，
不作为提交分数。硬件声明仅为：

```text
x86_64 file-backed functional lifecycle workload
```

## 校准改动

- runner 从旧 layout v3 切换到实际使用的 v4 clean-free pool；
- 同时启用并验证 direct write 与 direct read，Blob/staging/legacy 必须为零；
- 增加明确的 `x86_64-file-backed` claim，不伪装成 CXL-NUMA；
- 删除源码归档、bundle SHA256 和固定配置 hash；配置仍逐字段验证 workload geometry；
- 接受同一 IO500 tag 后的干净 git-describe identity，并要求 program/verifier 完全一致；
- direct-read trace 检查器识别 `read_only` 与 `unmap_ack_not_revoke` 两个定义明确的成功诊断；
- 补齐 lifecycle `sync/syncfs`，禁止 LegoFS durability boundary 落到宿主内核。

## 权威基线

```text
.cxl-bi-runs/I09-io500-baseline-v3-bundle/result.json
```

三个修改前性能样本为：

```text
.cxl-bi-runs/I09-io500-baseline-bundle/io500-results/result.txt
.cxl-bi-runs/I09-io500-baseline-v2-bundle/io500-results/result.txt
.cxl-bi-runs/I09-io500-baseline-v3-bundle/io500-results/result.txt
```

前两次 IO500 workload 本身完成，但分别被旧 direct-read trace checker 和 `sync` escape gate 拒绝；只将
其 phase 数值作为重复性能样本。v3 是完整 accepted 结果。

## 三次中位数基线

| phase | score 中位数 | 单位 |
|---|---:|---|
| IOR easy write | 0.011240 | GiB/s |
| IOR hard write | 0.000446 | GiB/s |
| IOR easy read | 0.061184 | GiB/s |
| IOR hard read | 0.002643 | GiB/s |
| IOR rnd4K easy read | 0.000238 | GiB/s |
| MDTest easy write | 0.037247 | kIOPS |
| MDTest hard write | 0.006804 | kIOPS |
| MDTest hard read | 0.054936 | kIOPS |

v3 完成 36 次 direct write 与 98 次 direct read，却产生 727 次 state-log append 和 547 次 durable
state barrier。payload checksum scans/bytes、Blob、staging、legacy、pending operation、protocol error 和
forbidden host forward 均为 0。这个 barrier/read 比例直接形成 I10 假设。
