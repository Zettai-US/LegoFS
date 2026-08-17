# I06：构建与 benchmark 意外重叠

## 现象

`20260814T210826.524125Z-734123` 启动时，上一条 RISC-V full build 实际仍在后台完成 Linux/image 与
manifest。该次 wall time 同时承受编译负载，不能归因于 candidate，已排除。

## 根因

外层命令返回了“仍在运行”的会话标识，却被误当成构建完成；没有等到原构建进程退出。

## 固定规则

1. build 命令必须取得最终 exit code 0；
2. 日志必须出现最终 `manifest .../build-manifest.json`；
3. benchmark 前确认没有本轮 build 子进程；
4. 被污染的 run 保留但不进入样本，不用清理工作树、patch、快照或 hash 来规避此问题。
