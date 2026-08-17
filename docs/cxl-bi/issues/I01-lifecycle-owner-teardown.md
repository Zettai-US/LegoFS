# I01：lifecycle owner teardown 缺失

## 现象

第一次候选 2C1S 的五类应用操作均完成，但最终结果失败：

```text
client-crash did not produce server owner teardown evidence
```

失败结果：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T191945.024456Z-632570/result.json
```

## 原因

`owner_teardowns` 只由 staged-I/O quarantine 递增。当前 E2E 使用 lifecycle-direct，连接断开时虽执行
`owner_died` 和资源清理，计数仍为 0。这是实现与 runner 语义不一致，不是 client-crash 数据错误。

## 处理

- 显式 `release_owner` 成功后消费 connection registration，后续正常 socket close 不算 owner death。
- 未显式释放的 lifecycle-direct/blob 连接断开时记录一次 teardown，并执行原有 owner cleanup。
- staged-I/O 继续由 quarantine 路径计数，避免重复累加。
- 新增单元测试，分别验证 graceful release 为 0、owner death 为 1。

## 结果

重跑结果通过：

```text
platform/CXLMemSim-riscv/out/legofs-type3/runs-2c1s/
  20260814T192943.928743Z-651594/result.json
```

最终 `owner_teardowns=1`，pending operation、active lease、quarantine 和残留进程均为 0。
