# 验证与交付

## Windows 构建

在 x64 的 MSVC 开发者 PowerShell 中准备 Windows SDK、CMake 3.28 或更新版本、Ninja、Git 和 Windows Python 3 启动器 `py`。把 `VCPKG_ROOT` 指向能读取 `vcpkg.json` 固定基线的 vcpkg 目录。首次配置时会构建静态依赖。调试构建使用 `windows-debug` 预设，产物位于 `build/windows-debug`。

如果 vcpkg 无法访问 `Microsoft\WindowsApps` 下的 `pwsh.exe` 别名，可以把 PowerShell 的实际安装目录放到 `PATH` 最前。

```powershell
$env:PATH = (@($PSHOME) + @($env:PATH.Split(';') | Where-Object { $_ -notlike "$env:LOCALAPPDATA\Microsoft\WindowsApps\*" })) -join ';'
```

从项目根目录执行构建和测试。

```powershell
cmake --preset windows-release
cmake --build --preset windows-release --parallel 6
ctest --preset windows-release
py -3 -B tests/acceptance/run_acceptance.py --server build/windows-release/server/cipple_server.exe --client build/windows-release/client/cipple_client.exe
```

CTest 覆盖编解码、网络、状态存储、Raft 持久化、应用回调和单节点集成。独立进程验收的判据见 [验收说明](../tests/acceptance/REQUIRED_HOOKS.md)。脚本失败时返回非零退出码，默认在系统临时目录生成报告。可用 `--output` 指定新的目录。文本和 JSON 报告列出命令和观测，`SHA256SUMS.txt` 记录校验值。

## 客户端

用 `--verbose` 查看版本。GET 和订阅打印观察版本，存在值时也打印修改版本。PUT 和 DELETE 成功时打印提交版本。版本信息写入标准错误，成功写入仍在标准输出打印 `OK`。

```powershell
$client = './build/windows-release/client/cipple_client.exe'
& $client --verbose --if-absent 7001 put demo feature 'mode=canary'
& $client --verbose 7001 get demo feature
```

假设上一条查询返回 `modification revision 12`，可以只在该键仍为版本 12 时修改它。实际运行时将 12 替换成查到的修改版本。

```powershell
& $client --verbose --if-revision 12 7001 put demo feature 'mode=production'
```

如果另一条写入已经成功，命令返回 `Version conflict`。重新读取后再决定是否覆盖。

PUT 和 DELETE 使用 UUIDv7。`--verbose` 会打印 `Write request ID`。若已发起的写入结果未知，命令行也会输出原 ID。默认等待时间为 10 秒。在原 ID 创建后的 60 秒内，可加上 `--request-id` 并填入该 ID，沿用相同参数、条件和分片重试。调整 `--timeout-ms` 或重新连接都不会续期。

收到 `Write request expired` 时，先用 GET 核对当前值和版本。原操作可能已经提交，直接换新 ID 重发有覆盖其他写入的风险。收到 `Invalid write timestamp` 时，检查 UUIDv7 和各机器的时钟。客户端时间最多允许超前 5 秒，落后会缩短可用窗口。集群记录的时间只前进，若 Leader 时间大幅跳到未来，校正后可能仍需等待其他时钟追上。

连续 5 秒没有消息发出时，SDK 会发送心跳。CLI 订阅可通过 `--heartbeat-ms` 调整这个间隔，SDK 使用 `ClientOptions::heartbeat_interval`。心跳间隔应小于服务端空闲期限，并为网络延迟留出余量。客户端连续三个间隔未收到完整消息时，会重连并重新登记订阅。

`--unsubscribe-after N` 在成功处理 N 个状态后退订，首次收到的缺失状态也计数。N 为 0 时注册后立即退订。`--timeout-ms` 控制请求和首次注册的等待期限，包含等待副本空出订阅名额的时间。已注册的订阅会持续运行。

## 连接和订阅限额

每个服务端进程单独设置下列正整数参数。使用 C++ 接口启动时，将 [ServerLimits](../server/src/server_limits.hpp) 传给 `Server::start`。

| 服务端选项 | 默认值 | 作用 |
|---|---:|---|
| `--max-connections` | 1024 | 应用连接数达到上限时关闭新接入的套接字 |
| `--max-subscriptions-per-connection` | 256 | 限制一条连接订阅的不同键数量 |
| `--max-subscriptions` | 16384 | 限制副本的订阅总数，同一键在不同连接上分别计数 |
| `--max-subscription-key-bytes` | 1024 | 应用名与键的原始字节数之和，参数最大为 16 MiB |
| `--max-buffer-bytes` | 268435456 | 全部应用连接共享的收发缓冲区额度，默认 256 MiB |
| `--idle-timeout-ms` | 15000 | 收到上一条完整有效消息后允许的静默时间，首条消息从接入时起算 |

满额时仍可替换本连接已登记的键。只有副本订阅总额已满时，SDK 才会在原连接上自动重试被拒绝的键。各状态见[订阅与恢复](behavior.md#订阅与恢复)。

单帧正文最多 16 MiB。单连接的发送队列最多容纳两个最大帧的字节数，包含长度前缀和正在发送的帧。共享额度计算正在接收的正文和排队、在途的编码帧，共享帧只计一次。接收空间不足时关闭该连接，普通响应或直接投递无法排入发送队列时也会关闭相应连接。共享额度不涵盖解码对象、系统套接字缓冲区、Raft 或 SQLite 的内存。

## 三节点示例

在开发者 PowerShell 中运行 `./scripts/demo.ps1` 可构建并验证三节点发布、离线删除和重新订阅。已有 Release 构建时传入 `-SkipBuild`。手动启动时，三个命令各在一个终端运行。应用端口为 7001 至 7003，节点间 Raft 端口为 7101 至 7103。`--peers` 只列其他成员，指定该选项时也要给出 `--raft-port`。

```powershell
./build/windows-release/server/cipple_server.exe 7001 replica-1.db --id 1 --raft-port 7101 --peers '2@127.0.0.1:7102,3@127.0.0.1:7103'
./build/windows-release/server/cipple_server.exe 7002 replica-2.db --id 2 --raft-port 7102 --peers '1@127.0.0.1:7101,3@127.0.0.1:7103'
./build/windows-release/server/cipple_server.exe 7003 replica-3.db --id 3 --raft-port 7103 --peers '1@127.0.0.1:7101,2@127.0.0.1:7102'
```

客户端命令使用应用端口。发布和查询可在多个端点上自动寻找可提交请求的节点。

```powershell
./build/windows-release/client/cipple_client.exe '127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003' put demo feature 'mode=canary'
```

## 静态分片示例

所有副本和客户端使用同一份分片表。每行依次填写分片 ID、片内成员 ID、应用端点和 Raft 端点，以空白分隔。`#` 之后是注释。分片 ID 可以从 0 开始，成员 ID 从 1 开始且在片内唯一，端点在整份表中唯一，端点使用单播 IPv4 和正端口。哈希算法见 [架构](architecture.md#静态分片)。将以下内容保存为 `shards.txt`。

```text
# shard-id member-id application-endpoint raft-endpoint
7  1  127.0.0.1:7001  127.0.0.1:7101
7  2  127.0.0.1:7002  127.0.0.1:7102
7  3  127.0.0.1:7003  127.0.0.1:7103
19 1  127.0.0.1:7011  127.0.0.1:7111
19 2  127.0.0.1:7012  127.0.0.1:7112
19 3  127.0.0.1:7013  127.0.0.1:7113
```

分片模式通过 `--shards`、`--shard-id` 和 `--id` 选择本机成员，应用端口必须与表内端点一致。应用默认绑定表内地址，`--bind` 只接受表内地址或 `0.0.0.0`。成员地址来自分片表，不使用 `--peers`、`--raft-host` 或 `--raft-port`。下面两条命令分别启动分片 7 和分片 19 的一名成员，其余四个副本按分片表替换应用端口、数据库名、`--shard-id` 和 `--id`。

```powershell
./build/windows-release/server/cipple_server.exe 7001 s7-n1.db --shards shards.txt --shard-id 7 --id 1
./build/windows-release/server/cipple_server.exe 7011 s19-n1.db --shards shards.txt --shard-id 19 --id 1
```

客户端提供 `--shards` 后省略端点参数，命令直接跟在选项之后。以下两个键分别由分片 7 和分片 19 管理。

```powershell
./build/windows-release/client/cipple_client.exe --shards shards.txt put sharding item1 'served by shard 7'
./build/windows-release/client/cipple_client.exe --shards shards.txt put sharding item0 'served by shard 19'
./build/windows-release/client/cipple_client.exe --shards shards.txt subscribe sharding item1
```

每个分片副本使用独立的新数据库。数据库绑定规范化布局和分片 ID，布局或分片 ID 变化后旧库会拒绝启动。

## 订阅组内转发

默认订阅直接从服务端获取状态。在可信内网中，组员可用 `--relay-member` 接收单跳转发，候选队长用 `--relay-port` 监听，端口 0 表示自动分配。`--relay-slots` 要求指定 `--relay-port`，默认 16，允许 1 到 64。服务端将队长会话的对端地址发给组员，该地址上的监听端口必须可达。

在不同终端启动这些订阅，让它们连接同一副本。

```powershell
./build/windows-release/client/cipple_client.exe --relay-port 7200 127.0.0.1:7001 subscribe demo feature
./build/windows-release/client/cipple_client.exe --relay-member 127.0.0.1:7001 subscribe demo feature
./build/windows-release/client/cipple_client.exe --relay-member 127.0.0.1:7001 subscribe demo feature
```

同一分支至少有两个就绪目标且直推帧达到 1024 字节时，服务端才尝试转发。路径不可用或确认超时后，服务端限速直推当前状态。`--relay-bytes-per-second` 和 `--relay-burst-bytes` 分别控制补发速率与突发容量，默认 8 MiB/s 和 32 MiB。速率必须为正，突发容量至少为 16 MiB 加 4 字节。

## 数据文件

各节点与客户端使用同一版本。应用表结构和副本传输格式已变更，请用新数据库启动实验。新版不会扫描并清理旧版的编号快照。

每个节点长期保存应用库 `<database>` 和日志库 `<database>.raft`。运行时独占 `<database>.raft.lock`。重启使用原来的两份数据库。正常压缩只更新检查点，单节点无需生成整库镜像。

仅在副本落后到日志无法补齐时，才会用到以下临时文件。文件名以 `<database>` 为前缀。

| 后缀 | 用途和清理时机 |
| --- | --- |
| `.snapshot.outgoing` | 发送方按需导出的 SQLite 镜像。最后一次传输释放后删除，准备好后 5 秒无人领取也会删除。 |
| `.snapshot.pending` | 接收方正在写入的镜像。连续 5 秒未收到后续分块，或节点正常退出时，清理未完成的传输。 |
| `.snapshot.pending.done` | 完整镜像的校验信息，由 `.snapshot.pending.done.tmp` 刷盘后原子改名。安装成功后先删标记再删镜像。 |

进程意外退出时，重启会清理未完成的临时文件，核验并继续安装带完成标记的镜像。带标记的镜像缺失或损坏时，节点会拒绝启动。备份前请停机，一起保存应用库、Raft 库、SQLite WAL 等关联文件，以及仍存在的 `.snapshot.pending` 和 `.snapshot.pending.done`。恢复时为临时镜像预留整库大小的空间，SQLite 空闲页也可能计入文件长度。

客户端不创建订阅数据库。进程重启时，应用重新登记所需的键和回调，SDK 从服务端核对当前值。服务端不可达期间，新进程无法从 SDK 获得配置。

单节点省略 `--peers` 和 `--raft-port` 即可运行，默认节点 ID 为 1。非分片多机部署用 `--bind` 选择应用监听地址，用 `--raft-port` 指定节点间端口。绑定地址无法作为其他节点可访问的单播 IPv4 时，用 `--raft-host` 声明 Raft 地址。`--snapshot-distance` 控制两次常规日志压缩之间的条目数，默认 256，必须为正。恢复期间可能提前创建检查点或暂缓压缩，详见[副本恢复](architecture.md#日志压缩与副本恢复)。
