# I16：同一 backing range 的 semantic-delta group commit

## 问题

IOR-hard 的 47,008 B 交错写会让多个 client 落入同一个 512 KiB backing range。旧路径把 backing
range 同时当作冲突、COW 和持久化单位，导致不重叠的逻辑写被串行化；每个请求还会制造一份完整
range candidate。

## 修改

- client 的 owner-private DAX candidate 只写应用实际修改的字节，并合并精确 dirty spans；
- server 允许同一 lifecycle group 中多个请求指向同一个 backing range；
- 每个 backing range 只产生一个新 generation：旧 immutable generation 提供未修改字节，多个
  candidate 按请求顺序合并，重叠写具有确定顺序；
- payload 持久化后只做一次 recovery-authority state barrier，再发布 generation；
- 非 primary candidate 在同一 durable state 中回收。

没有引入 Blob/TCP payload path、operation-sized extent、payload checksum 或 benchmark 特判。

## 实测

平台：giga2，10 client QEMU + 1 server QEMU，MPI，RISC-V，CXLMemSim SSD-stream，BI 开启，
`hard-smoke` 无逐 cacheline trace。

| 指标 | 修改前 | 修改后 |
|---|---:|---:|
| IOR-hard records/rank | 1 | 11 |
| write score (GiB/s) | 0.000055 | 0.000287 |
| read score (GiB/s) | 0.001505 | 0.002530 |
| write 有效吞吐变化 | — | 5.22x |
| grouped requests / groups / items | 0 / 10 / 10 | 98 / 2 / 100 |
| merged ranges / items / dirty bytes | 0 / 0 / 0 | 20 / 100 / 5,170,880 |
| coherent acquire bytes | 163,476,640 | 120,514,240 |

修改后 phase 时间从 8.161 s 增至 16.922 s，是因为 11 倍工作量；不能据此判断回退。吞吐量是可比
指标。read score 提高 68.1%。两轮均通过 IO500 数据完整性检查，Blob/staging/legacy payload 计数均为
0。

## 结论与下一步

semantic conflict unit 与 backing/persistence unit 必须分离；一个 backing range 一个 immutable
generation 是正确且更快的模型。修改后服务端 `prepare` 仍为主要开销：它需要逐 cacheline 接收 dirty
ownership，并为新 generation 物化数据。下一轮只分解并优化该阶段，不重新增加第二套 payload 协议。
