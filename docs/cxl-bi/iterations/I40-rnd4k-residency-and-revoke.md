# I40：random-4K residency 与 direct-map revoke

状态：`ACCEPTED`
日期：2026-08-17

## 修改

- 64 KiB coherence range 内增加 4 KiB resident/writable masks；
- sequential fault 可装入同 range 的 page run，random fault 只装入实际 4 KiB page；
- retained-M rearm 遇到已改变的 local snapshot 时重新获取 permission；
- TCG notifier 用 atomic active claim 去重，并以 BQL + `run_on_cpu()` 同步执行目标 vCPU flush；
- 保持 `unmap/TLB revoke < snoop ACK < owner handoff`。

## 验证与决定

QEMU focused tests 30/30；1C1S、2C1S、2C2S、10C2S 四个 rnd4k topology 全部通过。10C2S
rnd4k 提升 `97.8%`、SSD faults 降低 `54.3%`，接受 4 KiB residency 和两项 race 修复。

完整数据与组件归因见
[`../../perf/ior-rnd4k-4k-residency.md`](../../perf/ior-rnd4k-4k-residency.md)。下一轮只处理测量中占主项
的逐 range permission RTT：write 为 GETM/PUTM，rnd4k 为 GETS/PUTS；不增加 TLB batching 或逐事件日志。
