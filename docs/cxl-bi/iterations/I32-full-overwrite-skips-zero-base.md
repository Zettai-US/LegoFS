# I32：完整初始覆盖不建立零基底

状态：`ACCEPTED`
日期：2026-08-16

## 问题与修改

I31 会先把所有新 range 清零，再写 application dirty span。顺序大写首次完整覆盖整个 range 时，清零结果
必然全部被覆盖，产生无用的 DAX store、coherence acquire 和 persistence 流量。

client 现在只在首次写没有完整覆盖 canonical range 时建立零基底：

```text
new range && dirty span != complete range -> zero + write
new range && dirty span == complete range -> direct write
existing range                         -> preserve COW base
```

判断只依赖逻辑范围与 dirty span，不识别 IO500、文件名、transfer size 或 rank。server 的
writer-persisted、persist-before-publish、已有 generation COW 和 BI reclaim 规则不变。

## 固定 easy-smoke

10 client、1 server、每 rank 64 MiB、1 MiB transfer：

| 指标 | 前测 | 后测三次 | 后测中位数 | 变化 |
|---|---:|---:|---:|---:|
| IOR-easy write | 14.0025 s | 11.1935/11.4596/11.0623 s | 11.1935 s | -20.06% |
| write GiB/s | .045053 | .056509（中位数） | .056509 | +25.43% |
| IOR-easy read | — | 三次中位数 9.1709 s | 9.1709 s | — |

工作量保持 640 MiB、640 个 commit item；grant 及 fence 数没有变化。因此提升来自删除被完整覆盖的零写，
不是缩减工作量或改走 TCP payload。

## 验证

- 单测覆盖完整覆盖、partial head/tail 和已有 generation；
- 三次 E2E 均通过数据 verifier、lifecycle/BI 和进程清理检查；
- Blob、staged、legacy payload、timeout、protocol/delivery/server-copy error 和 forbidden LegoFS forward 为 0。
