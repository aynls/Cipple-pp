# 验证与交付

## Windows 构建

在目标架构为 x64 的 Visual Studio Developer PowerShell 中构建。需要 MSVC C++ 工具集、Windows SDK、CMake 3.28 或更新版本、Ninja 和 Git。独立进程验收和示例需要 Windows Python 3 启动器 `py`。

使用 vcpkg `2026.10.16` 的 registry，可在该标签的检出目录运行 `bootstrap-vcpkg.bat` 获取配套的 `2026-09-26` 工具。将当前开发者终端的 `VCPKG_ROOT` 设为此目录。Visual Studio 自带的旧版 vcpkg 可能无法读取该基线的工具清单。 [vcpkg registry 发行版](https://github.com/microsoft/vcpkg/releases/tag/2026.10.16) · [vcpkg 工具发行版](https://github.com/microsoft/vcpkg-tool/releases/tag/2026-09-26)

如果 vcpkg 报告无法访问 `Microsoft\WindowsApps` 下的 `pwsh.exe` 别名，可在当前开发者终端使用 PowerShell 的实际安装目录。

```powershell
$windowsAppsAliases = Join-Path $env:LOCALAPPDATA 'Microsoft\WindowsApps'
$remainingPaths = $env:PATH.Split(';', [StringSplitOptions]::RemoveEmptyEntries) | Where-Object {
  -not $_.Trim('"').StartsWith($windowsAppsAliases, [StringComparison]::OrdinalIgnoreCase)
}
$env:PATH = (@($PSHOME) + @($remainingPaths)) -join ';'
```

在项目根目录执行以下命令。首次配置时，vcpkg 从 `vcpkg.json` 指定的基线构建静态库。

```powershell
cmake --preset windows-release
cmake --build --preset windows-release --parallel 6
ctest --preset windows-release
py -3 -B tests/acceptance/run_acceptance.py --server build/windows-release/server/cipple_server.exe --client build/windows-release/client/cipple_client.exe
```

调试构建可使用 `windows-debug` 预设，产物位于 `build/windows-debug`。

CTest 覆盖缓冲区与帧编解码、TCP 会话、分片表和错误分片响应、SQLite 事务、Raft 持久化、订阅存储和单节点请求。黑盒脚本启动独立进程，验证以下行为。

- 请求 UUID 去重、增量更新与补发、删除和读取结果。
- 实时订阅、持久回放、订阅回执和客户端换节点。
- 多数派提交、停止 Leader 后换主以及孤立节点拒绝写入和查询。
- 离线副本安装快照、追赶尾部日志、进程重启以及过旧订阅游标处理。
- 分片间的数据隔离、错误分片响应、片内订阅续传以及单片失去多数派时其他分片的服务能力。
- 持久订阅组内单跳转发、组员过半超时后的换队长、补发及迟到回执处理。

结果记录在控制台显示的报告目录。文本报告列出命令和观测，JSON 便于后续处理。SHA256 文件记录被测二进制与报告的校验值。

## 三节点示例

在当前开发者 PowerShell 中运行 `./scripts/demo.ps1` 可构建并验证三节点的持久订阅。已有 Release 构建时，可以传入 `-SkipBuild` 直接运行示例。测量提交与分发开销时使用性能测量工具。 [性能测量](../bench/README.md)

下面的三个命令各在一个终端运行。应用端口是 7001 至 7003，节点间 Raft 端口是 7101 至 7103。`--peers` 只列其他成员；本节点的成员 ID 和 Raft 端口来自 `--id` 与 `--raft-port`。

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

所有副本和客户端使用同一份分片表。每行依次填写分片 ID、片内成员 ID、应用端点和 Raft 端点，以空白分隔。端点使用单播 IPv4 和正端口。`#` 开始的内容是注释。分片 ID 可以从 0 开始，成员 ID 从 1 开始且在片内唯一，端点在整份表中唯一。

将以下内容保存为 `shards.txt`。

```text
# shard-id member-id application-endpoint raft-endpoint
7  1  127.0.0.1:7001  127.0.0.1:7101
7  2  127.0.0.1:7002  127.0.0.1:7102
7  3  127.0.0.1:7003  127.0.0.1:7103
19 1  127.0.0.1:7011  127.0.0.1:7111
19 2  127.0.0.1:7012  127.0.0.1:7112
19 3  127.0.0.1:7013  127.0.0.1:7113
```

哈希输入依次是应用名称和键，每部分由八字节大端长度和原始字节组成。系统使用 64 位 FNV-1a，对分片数取模，按分片 ID 升序选出目标。系统按 ID 规范化布局，交换文件行时路由和数据库绑定保持一致。

在不同终端分别启动以下进程。分片模式通过 `--shards`、`--shard-id` 和 `--id` 选择本机成员，应用端口必须与表内端点一致。应用默认绑定表内地址，Raft 成员地址由分片表提供。

```powershell
./build/windows-release/server/cipple_server.exe 7001 s7-n1.db --shards shards.txt --shard-id 7 --id 1
./build/windows-release/server/cipple_server.exe 7002 s7-n2.db --shards shards.txt --shard-id 7 --id 2
./build/windows-release/server/cipple_server.exe 7003 s7-n3.db --shards shards.txt --shard-id 7 --id 3
./build/windows-release/server/cipple_server.exe 7011 s19-n1.db --shards shards.txt --shard-id 19 --id 1
./build/windows-release/server/cipple_server.exe 7012 s19-n2.db --shards shards.txt --shard-id 19 --id 2
./build/windows-release/server/cipple_server.exe 7013 s19-n3.db --shards shards.txt --shard-id 19 --id 3
```

客户端提供 `--shards` 后省略端点参数，命令直接跟在选项之后。以下两个键分别由分片 7 和分片 19 管理。

```powershell
./build/windows-release/client/cipple_client.exe --shards shards.txt put sharding item1 'served by shard 7'
./build/windows-release/client/cipple_client.exe --shards shards.txt put sharding item0 'served by shard 19'
./build/windows-release/client/cipple_client.exe --state subscriber.db --shards shards.txt subscribe sharding item1
```

部署时为每个分片副本分配独立的新数据库。分片数据库绑定规范化布局和分片 ID。

## 持久订阅组内转发

本功能部署于可信内网。带 `--state` 的订阅客户端自动参与组内转发接收。候选队长还必须用 `--relay-port` 打开组员可访问的监听端口；`--relay-port` 需要 `--state`，端口为 0 时由操作系统分配。`--relay-slots` 需要 `--relay-port`，指定队长可同时承担的组员连接数，默认 16，允许 1 到 64。Server 使用队长会话的对端地址下发端点，组员应能在该地址访问监听端口。

在不同终端启动这些订阅，示例中的各客户端连到同一副本。

```powershell
./build/windows-release/client/cipple_client.exe --state captain.db --relay-port 7200 127.0.0.1:7001 subscribe demo feature
./build/windows-release/client/cipple_client.exe --state member-1.db 127.0.0.1:7001 subscribe demo feature
./build/windows-release/client/cipple_client.exe --state member-2.db 127.0.0.1:7001 subscribe demo feature
```

每个分支最多包含一名队长和八名组员。同一分支至少有两名已通过就绪链路连接的组员能接收同一事件，且编码后的分发帧至少为 1 KiB 时，Server 才选用转发。回执窗口为两秒，恢复队列最多保存 1,024 项任务。

Server 的 `--relay-bytes-per-second` 和 `--relay-burst-bytes` 调整恢复带宽，默认分别为 8 MiB/s 和 32 MiB。速率必须为正，桶容量至少能容纳 16 MiB 帧体加 4 字节长度前缀。

## 数据文件

服务器以 `<database>` 为应用数据库，在同目录创建 `<database>.raft` 日志库和 `<database>.snapshot.*` 快照文件。备份或迁移节点时，把这些文件以及对应的 SQLite WAL 文件作为一组处理。`.raft` 库绑定成员 ID 和 Raft 地址；分片副本还绑定分片 ID 和规范化布局。

单节点省略 `--peers` 和 `--raft-port` 即可运行，默认节点 ID 为 1。非分片多机部署用 `--bind` 选择应用监听地址，用 `--raft-port` 指定节点间端口；当应用绑定地址不是其他节点可访问的单播 IPv4 时，用 `--raft-host` 声明 Raft 地址。`--snapshot-distance` 控制相隔多少条日志触发快照，默认 256 条。分片模式的成员地址来自分片表，不使用 `--peers`、`--raft-host` 或 `--raft-port`。

客户端 `--state` 库保存订阅事件和游标；备份或迁移订阅者时，将它和 SQLite WAL 文件作为一组处理。每个状态库专用于一个部署。实验部署从新的服务器数据库和订阅状态库开始。重启副本时，保留本次部署的应用数据库、Raft 日志和快照。遇到订阅历史已裁剪时，可根据客户端给出的最小游标显式选择 `--resume-after`。
