# I34：只读 open 合并 metadata 与 read snapshot

状态：`ACCEPTED_AS_CONTROL_SIMPLIFICATION`
日期：2026-08-16

## 问题与修改

只读 fd 原先先 lookup metadata，再串行调用 `acquire_read_snapshot`。这两个控制 RPC 都属于同一个
close-to-open 读视图。server 现在可在 metadata 回复中附带 bounded immutable snapshot；client 校验后
安装，DAX payload、publication descriptor、BI 和 generation lifetime 不变。

未读取的只读 fd 也可能已取得 snapshot，因此 `close()` 必须释放该 lifetime。新增测试在 `open()` 后、
任何 `read()` 前观察到一个 active lease，并证明直接 `close()` 后归零。超过 snapshot 上限或不支持 direct
read 时仍使用原有 bounded range-grant fallback。

## 固定 metadata-smoke

前测为 I33 三次；后测三次：

| 指标 | I33 中位数 | I34 三次 | I34 中位数 | 变化 |
|---|---:|---:|---:|---:|
| MDTest-hard read | 18.4214 s | 18.3580/17.9412/18.5367 s | 18.3580 s | -0.34% |
| hard read kIOPS | — | .074972/.076851/.073838 | .074972 | — |
| MDTest-easy write | 2.8450 s | 3.0198/3.0063/3.1271 s | 3.0198 s | +6.14% |
| MDTest-hard write | 7.0731 s | 7.0855/6.9639/7.2032 s | 7.0855 s | +0.18% |

每轮 10-rank 精确计数：

| 控制/数据事件 | I33 | I34 |
|---|---:|---:|
| standalone read acquire RPC | 1,280 | **0** |
| snapshot lifetime | 1,280 | 1,280 |
| snapshot release RPC | 1,280 | 1,280 |
| demand DAX map | 1,280 | 1,280 |
| descriptor load | 2,560 | 2,560 |
| Blob read/write RPC | 0/0 | 0/0 |

## 判断

该修改删除了一个语义重复的 RPC，且让 open 明确建立 close-to-open read view，因此保留；但 -0.34% 不构成
可宣称的性能提升，easy-write 波动也不能归因于读路径。结果说明 hard-read 的下一批主要成本仍是每文件
snapshot 处理、同步 close release 和 DAX map/unmap，不能继续靠合并 metadata RPC 获得大幅提升。

本地 workspace 测试为 client 44/44（另 2 ignored）、common 213/213、server 38/38，全部集成与 crash
测试通过。三次 E2E 均 `status=passed`、verifier 通过；forbidden forward、timeout、protocol/delivery/
server-copy error、Blob/staged/legacy payload 和残留进程为 0。
