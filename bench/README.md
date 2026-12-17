# 性能测量

按 [Windows 构建说明](../doc/delivery.md#windows-构建) 配置项目。在根目录执行以下命令。

```powershell
cmake --build --preset windows-release --target cipple_bench
$bench = './build/windows-release/bench/cipple_bench.exe'
& $bench codec --subs 32 --reps 1000 --value-bytes 256
& $bench fanout --subs 32 --ops 50 --warmup 5 --value-bytes 256
& $bench commit --ops 100
```

`codec` 测量帧编码，`fanout` 测量回环扇出。`--reverse` 交换每轮中两个变体的先后顺序。`commit` 在新建的数据库上对比 I/O 线程和专用线程执行 SQLite 事务的开销。

## 端到端订阅

两个驱动都要求发布者连接当前 Leader。C++ 的 `--server` 同时接收所有订阅。Python 的 `--servers` 接受逗号分隔的端点，第一项用于发布，订阅者按下标轮流分配到各副本。以下示例假设本机 7001 是 Leader。

每个订阅者占用一条应用连接，发布者还要占用 Leader 的一条连接。并发数应留在[副本限额](../doc/operations.md#连接和订阅限额)内。两个驱动在长时间没有业务流量时发送心跳，心跳响应不计入写入或推送统计。使用较长的 `--gap-ms` 时，C++ 驱动的 `--deadline-ms` 还需覆盖整个发布过程。

```powershell
& $bench drive --server 127.0.0.1:7001 --app bench --key state --subs 8 --ops 30
py -3 -B bench/wire_driver.py --servers 127.0.0.1:7001 --app bench --key state --subs 8 --ops 30 --out out/wire.json
```

每次运行独占测试键。订阅者收到并回执初始状态后才开始发布。两个驱动都在每次 PUT 前生成 UUIDv7，写入值的前 16 字节以关联响应和推送的修改版本。`--value-bytes` 包含这 16 字节。Python 的 `--t0` 仅作为报告标识。跨机运行时应同步驱动和集群的时钟，遵守[写入有效期](../doc/behavior.md#配置与写入)。

延迟从发送 PUT 前开始，到解析出推送状态后、发送回执前结束。成功要求所有写入获确认，且每个订阅者都看到最后一次写入。连续更新可能被合并，`--gap-ms 0` 可以检验这种负载下的收敛情况。

覆盖率是已观测到的「写入、订阅者」组合占比。延迟分位数只统计实际收到的状态。Python 的 `completed_ops` 统计所有订阅者都观察到的写入数，`goodput_ops` 由这个计数计算。判断最终状态是否送达时，查看 `converged_subscribers` 和 `errors`。
