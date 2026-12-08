# 验证与交付

## Windows 构建

需要 x64 的 MSVC C++ 工具集、Windows SDK、CMake 3.28 或更新版本、Ninja 和 Git；独立进程验收还需要 Windows Python 3 启动器 `py`。把当前开发者终端的 `VCPKG_ROOT` 指向 vcpkg 检出目录：项目按 `vcpkg.json` 的基线 `9eec002df1cd109f8f104cd966a763daf9751489` 构建静态依赖，vcpkg 版本必须能读取该基线，Visual Studio 自带的旧版可能不行；必要时在对应标签的检出目录运行 `bootstrap-vcpkg.bat` 获取配套工具。

如果 vcpkg 报告无法访问 `Microsoft\WindowsApps` 下的 `pwsh.exe` 别名，把 PowerShell 的实际安装目录放到 `PATH` 最前：

```powershell
$env:PATH = (@($PSHOME) + @($env:PATH.Split(';') | Where-Object { $_ -notlike "$env:LOCALAPPDATA\Microsoft\WindowsApps\*" })) -join ';'
```

在项目根目录执行以下命令；首次配置时 vcpkg 会从基线构建依赖。调试构建使用 `windows-debug` 预设，产物位于 `build/windows-debug`。

```powershell
cmake --preset windows-release
cmake --build --preset windows-release --parallel 6
ctest --preset windows-release
py -3 -B tests/acceptance/run_acceptance.py --server build/windows-release/server/cipple_server.exe --client build/windows-release/client/cipple_client.exe
```

CTest 覆盖缓冲区与帧编解码、TCP 会话、分片表、SQLite 事务、Raft 持久化、订阅存储和单节点请求。验收脚本启动独立进程做黑盒验证，判据见 [独立进程验收](../tests/acceptance/REQUIRED_HOOKS.md)；任一用例未通过时脚本以非零状态退出。报告目录默认是新建的系统临时目录，可用 `--output` 指定，其中文本报告列出命令和观测，JSON 便于后续处理，SHA256 文件记录被测二进制与报告的校验值。

## 三节点示例

在当前开发者 PowerShell 中运行 `./scripts/demo.ps1` 可构建并验证三节点的持久订阅；已有 Release 构建时传入 `-SkipBuild`。手动启动时，三个命令各在一个终端运行：应用端口是 7001 至 7003，节点间 Raft 端口是 7101 至 7103。`--peers` 只列其他成员，本节点的成员 ID 和 Raft 端口来自 `--id` 与 `--raft-port`，给出 `--peers` 时必须同时给出 `--raft-port`。

```powershell
./build/windows-release/server/cipple_server.exe 7001 replica-1.db --id 1 --raft-port 7101 --peers '2@127.0.0.1:7102,3@127.0.0.1:7103'
./build/windows-release/server/cipple_server.exe 7002 replica-2.db --id 2 --raft-port 7102 --peers '1@127.0.0.1:7101,3@127.0.0.1:7103'
./build/windows-release/server/cipple_server.exe 7003 replica-3.db --id 3 --raft-port 7103 --peers '1@127.0.0.1:7101,2@127.0.0.1:7102'
```

客户端命令使用应用端口；发布和查询可在多个端点上自动寻找可提交请求的节点。

```powershell
./build/windows-release/client/cipple_client.exe '127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003' put demo feature 'mode=canary'
```

## 静态分片示例

所有副本和客户端使用同一份分片表。每行依次填写分片 ID、片内成员 ID、应用端点和 Raft 端点，以空白分隔；`#` 之后是注释。分片 ID 可以从 0 开始，成员 ID 从 1 开始且在片内唯一，端点在整份表中唯一，端点使用单播 IPv4 和正端口。哈希算法见 [架构](architecture.md#静态分片)。将以下内容保存为 `shards.txt`：

```text
# shard-id member-id application-endpoint raft-endpoint
7  1  127.0.0.1:7001  127.0.0.1:7101
7  2  127.0.0.1:7002  127.0.0.1:7102
7  3  127.0.0.1:7003  127.0.0.1:7103
19 1  127.0.0.1:7011  127.0.0.1:7111
19 2  127.0.0.1:7012  127.0.0.1:7112
19 3  127.0.0.1:7013  127.0.0.1:7113
```

分片模式通过 `--shards`、`--shard-id` 和 `--id` 选择本机成员，应用端口必须与表内端点一致。应用默认绑定表内地址，`--bind` 只接受表内地址或 `0.0.0.0`；成员地址来自分片表，不使用 `--peers`、`--raft-host` 或 `--raft-port`。下面两条命令分别启动分片 7 和分片 19 的一名成员，其余四个副本按分片表替换应用端口、数据库名、`--shard-id` 和 `--id`。

```powershell
./build/windows-release/server/cipple_server.exe 7001 s7-n1.db --shards shards.txt --shard-id 7 --id 1
./build/windows-release/server/cipple_server.exe 7011 s19-n1.db --shards shards.txt --shard-id 19 --id 1
```

客户端提供 `--shards` 后省略端点参数，命令直接跟在选项之后。以下两个键分别由分片 7 和分片 19 管理。

```powershell
./build/windows-release/client/cipple_client.exe --shards shards.txt put sharding item1 'served by shard 7'
./build/windows-release/client/cipple_client.exe --shards shards.txt put sharding item0 'served by shard 19'
./build/windows-release/client/cipple_client.exe --state subscriber.db --shards shards.txt subscribe sharding item1
```

每个分片副本使用独立的新数据库：数据库绑定规范化布局和分片 ID，布局或分片 ID 变化后旧库会拒绝启动。

## 持久订阅组内转发

本功能部署于可信内网。带 `--state` 的订阅客户端自动参与组内转发接收；候选队长还必须用 `--relay-port` 打开组员可访问的监听端口，端口为 0 时由操作系统分配。`--relay-port` 需要 `--state`，`--relay-slots` 需要 `--relay-port`，后者指定队长可同时承担的组员连接数，默认 16，允许 1 到 64。Server 使用队长会话的对端地址下发端点，组员应能在该地址访问监听端口。

在不同终端启动这些订阅，示例中的各客户端连到同一副本。

```powershell
./build/windows-release/client/cipple_client.exe --state captain.db --relay-port 7200 127.0.0.1:7001 subscribe demo feature
./build/windows-release/client/cipple_client.exe --state member-1.db 127.0.0.1:7001 subscribe demo feature
./build/windows-release/client/cipple_client.exe --state member-2.db 127.0.0.1:7001 subscribe demo feature
```

Server 只在分支内有足够多的就绪组员、且分发帧足够大时才选用转发，否则直接推送；转发路径不可用或确认超时时按速率预算补发。`--relay-bytes-per-second` 和 `--relay-burst-bytes` 调整补发带宽，默认分别为 8 MiB/s 和 32 MiB；速率必须为正，突发容量至少要容纳一个最大帧。

## 数据文件

服务器以 `<database>` 为应用数据库，在同目录创建 `<database>.raft` 日志库、`<database>.snapshot.*` 快照文件和运行期独占的 `<database>.raft.lock`。备份或迁移节点时，把同目录的这些文件连同 SQLite WAL 文件作为一组处理：未被引用的快照文件会被自动清理，不能只拷其中一部分。`.raft` 库绑定成员 ID 和 Raft 地址，分片副本还绑定分片 ID 和规范化布局。

单节点省略 `--peers` 和 `--raft-port` 即可运行，默认节点 ID 为 1。非分片多机部署用 `--bind` 选择应用监听地址，用 `--raft-port` 指定节点间端口；绑定地址不是其他节点可访问的单播 IPv4 时，用 `--raft-host` 声明 Raft 地址。`--snapshot-distance` 控制相隔多少条日志触发快照，默认 256 条。

客户端 `--state` 库保存订阅事件和游标，备份或迁移订阅者时同样连同 SQLite WAL 文件一起处理；每个状态库专用于一个部署。实验部署从新的服务器数据库和订阅状态库开始，重启副本时保留本次部署的全部数据文件。遇到订阅历史已裁剪时，可根据客户端给出的最小游标显式选择 `--resume-after`。
