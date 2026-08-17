# I07：clean-free extent 消除分配热路径清零

状态：`SPLIT -> I08（最终组合接受）`
日期：2026-08-15
对应问题：P04、P07

## 结论

I06 的 64 KiB first write 仍有 18,560 次 GETM，其中恰好 16,384 次来自分配时清零 1 MiB logical
extent。I07 引入 layout v4 的 clean-free contract：

```text
fresh pool 明确零初始化
allocate 只取 clean extent，不写 payload
release 先 sanitize + persist，再把 extent 放回 free allocator
```

因此成本没有被删除或隐藏：它从每次分配热路径移动到 provision/reclaim，并为后续异步 scrub queue
留下清晰边界。sanitize 失败会 latch backend，extent 不会进入 free list。v3 pool 不会被解释成 v4。

当前 BI runner 每次创建新的 sparse Type-3 backing file，满足 fresh-zero 前提。真实设备只有在完成可信
provision/sanitize 后才能启用该 profile，详见
[`../issues/I07-clean-pool-provisioning-boundary.md`](../issues/I07-clean-pool-provisioning-boundary.md)。

## 1C1S

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs/
  20260814T212249.866161Z-754304/result.json
  20260814T212334.706198Z-754459/result.json
  20260814T212406.642531Z-754570/result.json
```

| 指标 | I06 | I07 中位数 | 变化 |
|---|---:|---:|---:|
| 64 KiB write | 3.424492 s | 0.753438 s | -78.00%（4.55x） |
| 64 KiB read | 0.468102 s | 0.492466 s | +5.20% |
| GETM | 18,560 | 2,176 | -16,384，-88.28% |
| `SNP_DATA_INV` | 2,048 | 1,024 | -50% |

相对 I03，write 减少 79.83%，约 4.96x。三次均通过且 GETM 恒为 2,176，结构性计数与删除的
1 MiB/64 B 清零完全吻合。

## 2C1S

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T212518.177195Z-754794/result.json
```

| case | 时间 |
|---|---:|
| client-crash | 12.654584 s |
| disjoint-write | 10.328019 s |
| same-range | 7.670342 s |
| shared-read | 1.363889 s |
| writer-reader-handoff | 1.555162 s |
| 合计 | 33.571996 s |

合计较 I03 减少 27.42%，较 I06 减少 22.94%；错误和 residue 均为 0。由于 1C read protected metric
退化超过 3%，本轮没有单独关闭决策，而是立即进入 I08；I07+I08 的最终组合同时恢复 read 并保留
write 收益。
