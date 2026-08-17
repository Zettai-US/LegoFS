# I07：clean-free pool 的 provision 边界

## 风险

layout v4 分配时不再清零 payload。若把含旧数据、未 sanitize 的介质直接声明为 clean，可能把旧文件
字节暴露给新 extent。

## 当前成立条件

BI runner 每次创建全新的 sparse Type-3 backing file；其逻辑字节初始为零。release 路径又在更新
descriptor/free metadata 之前同步 sanitize 并 persist，因此同一 pool 内复用仍为零。

## 生产规则

- 只有经过可信 format/provision 或完整 sanitize 的设备才能创建 v4 pool；v3 不能原地误读为 v4。
- sanitize 失败时 latch backend 且不释放 extent。
- 后续性能版使用 `dirty retire queue -> async scrub -> clean free queue`；allocator 只能消费 clean queue。
- 在上述后台队列完成前，不得为了速度跳过 release sanitize。
