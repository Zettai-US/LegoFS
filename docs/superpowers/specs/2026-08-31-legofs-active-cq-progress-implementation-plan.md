# LegoFS Active CQ Progress Implementation Plan

> 文档不提交。只修改 LegoFS client 与必要的测试/runner contract；不修改 QEMU、CXLMemSim、Linux、
> 固件或 CXL capability。

## 1. 同一二进制 A/B 与证据

- 在 client 增加 `timer_sleep/cooperative_yield` wait mode，默认 candidate。
- 增加 empty poll、spin、yield、timer-sleep process-local counters并随现有 CXL evidence 一次导出。
- runner 使用固定短 boot token，把同一模式传给 init 和所有 MPI rank；result topology 与 evidence
  不一致即失败。
- Python contract test 覆盖参数、boot token、rank export、非法 evidence 与 counter 一致性。

## 2. Timer-free active request progress

- 保留前 64 次 bounded spin。
- candidate 在其后调用 Tokio cooperative yield，不创建 timer，不改变 ownership/cursor。
- baseline 保留原 10 us timer sleep，仅供同一 payload paired experiment。
- targeted Rust tests、Python tests和格式检查必须通过。

## 3. 远端门禁

- 本地源码同步到 `vlm-server:/home/guokc/mypro/gnn-mount-sda1/CXLMemSim-riscv`。
- `rebuild_legofs_io500_payload.sh --jobs 64`；平台 hash 前后必须相同。
- 先各跑一轮 2C1S tiny correctness smoke，再至少五组交错 Off pairs。
- 计算 phase medians、总 elapsed throughput、MAD/rMAD、transport ns/request 与 wait-counter delta。
- 低于 20%：不提交，删除 candidate scoped changes，进入 command-count reduction。
- 通过：删除 baseline selector，重跑 2C1S、4C1S、6C1S，再精确提交代码/测试/runner，不提交 docs，
  不 push。
