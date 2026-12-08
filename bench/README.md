# 性能测量

完成 Windows 构建配置后，从项目根目录构建测量工具。 [Windows 构建](../doc/delivery.md#windows-构建)

```powershell
cmake --build --preset windows-release --target cipple_bench
build/windows-release/bench/cipple_bench.exe codec --subs 32 --reps 1000 --value-bytes 256
build/windows-release/bench/cipple_bench.exe fanout --subs 32 --ops 50 --warmup 5 --value-bytes 256
build/windows-release/bench/cipple_bench.exe commit --ops 100
```

`codec` 测量帧编码，`fanout` 测量回环扇出，`--reverse` 交换每轮中两个变体的先后顺序以消除顺序偏差；`commit` 用各自的新数据库对比在 I/O 线程和专用线程执行事务的 SQLite 开销。

`drive` 和 Python 驱动测量从发出写入请求到收到分发帧的时间。两者的发布端都必须能提交写入，即当前 Leader：`drive` 的 `--server` 与 Python 驱动的 `--servers` 第一项。`drive` 把发布者和全部订阅者连到这同一个端点，跨节点扇出使用 Python 驱动。

```powershell
build/windows-release/bench/cipple_bench.exe drive --server 127.0.0.1:7001 --subs 8 --ops 30
py -3 -B bench/wire_driver.py --servers 127.0.0.1:7001 --app bench --key durable --subs 8 --ops 30 --resume-after 0 --persist-sqlite out/readers --out out/wire.json
```

`--resume-after` 指定持久订阅的起始游标。Python 驱动在解析分发帧后计时，启用 `--persist-sqlite` 时在订阅者事务提交后计时。每次运行使用专用的配置键（`--key` 在整次运行内固定），比较结果时记录相同的负载和计时边界。
