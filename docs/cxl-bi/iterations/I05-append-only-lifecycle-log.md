# I05：append-only lifecycle state log

状态：`SPLIT -> I06`
日期：2026-08-15
对应问题：P07

## 结论

本轮把每次状态转换的“序列化全状态、临时文件、`fsync`、`rename`、父目录 `fsync`”改成带长度、
epoch 和 frame CRC 的 append-only state log，并每 256 个 frame checkpoint。恢复只接受最后一个完整
frame；torn tail 被截断，较新 checkpoint epoch 会忽略旧 log prefix。

它单独带来的性能收益没有达到 5% 门槛，因此不独立推进性能基线；实现作为 I06 两个 durable barrier
协议的必要基础保留，最终随 I06 一起接受。

## 正确性边界

- frame CRC 只保护恢复记录，不是 payload checksum；production payload 扫描仍为 0。
- 每个 durable append 在返回前完成 log flush；checkpoint 只压缩历史，不改变已确认 operation。
- op-id floor、server epoch、published generation、quarantine 和 free-list 均包含在恢复状态中。
- v1/v2 snapshot 可以迁移；torn frame、旧 epoch prefix 和 checkpoint crash 均有单测。

## 实测

1C1S：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs/
  20260814T204714.425160Z-720071/result.json
  20260814T204759.198734Z-720225/result.json
  20260814T204845.362711Z-720378/result.json
```

| 指标 | I03 | I05 三次 | I05 中位数 | 变化 |
|---|---:|---:|---:|---:|
| 64 KiB write | 3.734454 s | 3.668482 / 3.526464 / 3.645835 s | 3.645835 s | -2.37% |
| 64 KiB read | 0.442218 s | 0.507907 / 0.400202 / 0.434992 s | 0.434992 s | -1.63% |

2C1S：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T204938.640678Z-720527/result.json
```

五场景合计 45.023000 s，较 I03 的 46.255300 s 减少 2.66%。所有 exact-byte、crash、BI 和 cleanup
gate 通过。结果说明 append-only 方向正确，但“每个 transition 都 durable”仍是主串行项，必须继续
收敛 durable boundary。
