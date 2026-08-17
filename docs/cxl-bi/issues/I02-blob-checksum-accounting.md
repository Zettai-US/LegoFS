# I02：Blob checksum 计数被误当成 direct-path 失败

## 现象

删除 direct payload checksum 后，Blob fallback 单元测试仍需要非零 checksum，但新的全局
`payload_checksum_bytes/scans` 计数也随之增加，最初断言错误地要求所有路径均为 0。

## 原因

目标是 production lifecycle-direct payload checksum 为 0，不是删除 Blob transport 的一次完整性标签。
Blob 会显式搬运 payload；其 checksum 与 direct coherence 不属于同一语义和性能 profile。

## 处理

- direct store/read 使用 `LIFECYCLE_NO_PAYLOAD_CHECKSUM`，不扫描 payload；
- Blob write 保留一次 `candidate_checksum`；
- direct 测试断言计数不增加，Blob 测试继续验证非零 tag 与 byte correctness；
- BI strict-direct 结果继续要求 Blob/staging/legacy 计数为 0。

## 结果

common/client/server 测试、49 个 runner 测试、三次 1C1S 和最终 2C1S 均通过。production BI 结果的
`payload_checksum_bytes=0`、`payload_checksum_scans=0`，没有借动态 Blob fallback 完成操作。
