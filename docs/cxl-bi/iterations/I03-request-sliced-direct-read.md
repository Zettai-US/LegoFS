# I03：direct read 只访问请求字节

状态：`ACCEPTED`
日期：2026-08-15
对应问题：P06、P04

## 1. 结论

本轮已接受。direct read 仍对完整 immutable generation 持有 lease，并映射同一稳定 physical extent；
production 数据访问从完整 1 MiB generation 缩小为应用请求的 64 KiB slice。lifetime/reclaim 粒度没有
被错误地缩小为请求范围。

64 KiB 1C1S read 三次中位数从 I02 的 5.113473 s 降到 0.442218 s，减少 91.35%，约 11.56 倍。
相对 I01 为减少 91.09%，约 11.22 倍。对应 BI `GETS` 和 `SNP_DATA_DOWNGRADE` 均从 16,384 降到
1,024，正好由 1 MiB/64 B 收敛到 64 KiB/64 B。

## 2. 主假设与边界

I02 后 read 已不计算 production checksum，但 `lifecycle_read_direct_range` 仍读取完整 1 MiB，随后只
把 64 KiB 返回应用。该行为既不是 coherence 所需，也不是 read lease 所需。

主假设：

> lease 和 mapping identity 保持完整 generation，实际 load/copy 只覆盖请求 slice，可以消除 16 倍
> 数据与 coherence 放大，而不改变读到单一 generation、retire/reclaim 或可选 integrity profile。

本轮明确不做：不删除 read lease RPC，不引入长期 mapping，不改变 generation 粒度，不把旧 extent
提前复用，也不改变 proof profile 的 read-exclusive 配置。

## 3. 设计与正确性

- client 向 helper 传入 generation 内的 `read_offset/read_length`，并检查非零、加法溢出和越界。
- lease 仍绑定完整 `(file_id, logical range, generation, extent)`，所以 publish 与 reclaim 规则不变。
- mapping 仍覆盖 backend 要求的对齐 physical extent；只执行
  `mapping.read(mapping_offset + read_offset, read_length)`。
- production checksum tag 为 0 时直接返回 slice。
- 若显式 integrity profile 返回非零 checksum，仍读取并校验完整 generation，再切出请求数据；该慢路径
  不会伪装成 production 结果。
- read linearization point 仍是取得 published-generation lease；release 后旧 extent 才可能推进 reclaim。

因此本轮只减少 data-plane load/copy，不减少保护 physical lifetime 所需的 control-plane 覆盖范围。

## 4. 1C1S 结果

结果：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs/
  20260814T201319.520620Z-681910/result.json
  20260814T201355.824120Z-690704/result.json
  20260814T201431.876461Z-690881/result.json
```

| 指标 | I02 中位数 | I03 三次 | I03 中位数 | 变化 |
|---|---:|---:|---:|---:|
| 64 KiB write | 3.848400 s | 3.699233 / 3.734454 / 3.912516 s | 3.734454 s | -2.96% |
| 64 KiB read | 5.113473 s | 0.442218 / 0.413695 / 0.499000 s | 0.442218 s | -91.35% |
| `GETS` | 16,384 | 每次 1,024 | 1,024 | -93.75% |
| `SNP_DATA_DOWNGRADE` | 16,384 | 每次 1,024 | 1,024 | -93.75% |
| client actual direct-read bytes | 1,048,576 | 每次 65,536 | 65,536 | -93.75% |

三次均通过 exact-byte oracle、dirty handoff 顺序、无 fallback、无 BI error、无 pending state 和无残留
进程。server 的 `trusted_direct_read_bytes` 仍记录 lease 覆盖的 1 MiB，这是 control/lifetime accounting；
client counter 记录实际数据访问的 64 KiB。两者应在后续 telemetry 中改成明确名称，不能相加。

## 5. 2C1S 总回归

I03 candidate 的 mandatory 五场景结果：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T201542.210652Z-691140/result.json
```

| case | I01 | I03 | 时间减少 | 加速 |
|---|---:|---:|---:|---:|
| disjoint-write | 35.830492 s | 11.038626 s | 69.19% | 3.25x |
| same-range | 33.036589 s | 8.852572 s | 73.20% | 3.73x |
| writer-reader-handoff | 21.860951 s | 6.414668 s | 70.66% | 3.41x |
| shared-read | 20.902277 s | 6.520292 s | 68.81% | 3.21x |
| client-crash | 43.098683 s | 13.429142 s | 68.84% | 3.21x |
| 五场景合计 | 154.728991 s | 46.255300 s | 70.11% | 3.35x |

九个 client-case 均完成 exact-byte comparison。最终结果同时满足：

- `payload_checksum_bytes/scans=0`；
- 两次 inspection 的 coherent acquire 均精确对应累计 dirty bytes；
- timeout、protocol、delivery、server-copy failure 均为 0；
- `owner_teardowns=1`，active lease、pending operation、quarantine、active binding 和 owned process
  residue 均为 0；
- duplicate-host-id 和 missing-evidence negative control 均成功拒绝；
- 19,456 次 snoop、MODEL ACK 和 dirty completion 一一闭合。

## 6. 接受决定与下一问题

本轮只删除无效的 16 倍 read 数据访问，保持完整 generation lifetime 语义，收益在 1C1S 与全部
2C1S 场景中一致，因此接受。

剩余 read 热路径仍有 acquire/validate/release RPC 和每次 open/fstat/mmap/munmap；最终目标是
immutable publication descriptor + host-local epoch + 长期只读 mapping。write 现在约 3.73 s，远慢于
read 的 0.44 s；下一轮应先测量并减少 1 MiB prepare/COW、逐 transition state/trace fsync 和八次串行
RPC，而不是继续微调已非主导项的 read copy。
