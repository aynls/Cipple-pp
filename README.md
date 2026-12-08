# Cipple++

面向集群的 C++23 配置发布订阅系统。

Cipple++ 以 `(application, key)` 管理配置：写入、删除、增量和读取都经 Raft 提交，已提交的变更再按键分发给实时或持久订阅者。它关注的不只是保存一个键值，而是配置在集群中的确定性提交、幂等重试与可恢复传播。

## 特性

- **一致的提交与读取**：NuRaft 负责选主和复制；`PUT`、`DELETE`、增量与 `GET` 都进入 Raft 日志，读取按已提交前缀线性排序。
- **安全的幂等重试**：写请求按 UUID 去重。结果未知时，使用相同 UUID 和内容重试不会重复应用。
- **可恢复的订阅**：支持实时订阅和持久订阅；持久订阅用分片内分发序号作为游标，换副本后可续传，历史被裁剪时会明确报告最小可用游标。
- **增量发布**：增量引用同键仍保留的完整基底，可执行 `add_entry` 或 `remove_entry`，避免每次都传输完整值。
- **静态分片**：按键哈希路由到固定分片；每个分片拥有独立的 Raft 组、日志、快照和恢复过程。
- **面向扇出的订阅转发**：持久订阅可由内网中的单跳组内转发分担服务端推送压力。
- **明确的持久化边界**：SQLite 保存应用状态，独立的 Raft 数据库保存成员、日志与压缩边界，快照带校验并可恢复落后副本。

## 快速开始

当前交付和验收面向 Windows x64。需要 MSVC C++ 工具集、Windows SDK、CMake 3.28 或更新版本、Ninja、Git、Python 3 启动器 `py`，以及可用的 vcpkg 检出目录。先设置 `VCPKG_ROOT`，再在项目根目录执行：

```powershell
cmake --preset windows-release
cmake --build --preset windows-release --parallel 6
ctest --preset windows-release
```

首次配置会按 `vcpkg.json` 的固定基线构建 Boost.Asio、NuRaft、SQLite 和 GoogleTest。

### 运行一个单节点示例

在第一个终端启动服务端：

```powershell
./build/windows-release/server/cipple_server.exe 7001 demo.db
```

在第二个终端启动持久订阅：

```powershell
./build/windows-release/client/cipple_client.exe --state subscriber.db 127.0.0.1:7001 subscribe demo feature
```

在第三个终端发布配置：

```powershell
./build/windows-release/client/cipple_client.exe 127.0.0.1:7001 put demo feature 'mode=canary'
./build/windows-release/client/cipple_client.exe 127.0.0.1:7001 get demo feature
```

订阅终端会先输出 `Subscribed`，随后在发布提交并应用后输出 `mode=canary`。按 `Ctrl+C` 可退订；再次使用同一个 `subscriber.db` 启动时，客户端会从已保存的游标之后继续接收。

## 项目地图

| 路径 | 内容 |
| --- | --- |
| `common/` | 二进制协议、帧编解码、实体消息、TCP 会话与分片路由 |
| `server/` | 应用服务、Raft 状态机与持久化、SQLite 存储、订阅分发 |
| `client/` | 命令行客户端、订阅状态库、组内转发端点 |
| `tests/` | 单元、集成和独立进程黑盒验收测试 |
| `bench/` | 编解码、提交、扇出和端到端分发延迟测量 |
| `doc/` | 架构、行为协议、部署与验证文档 |

## 深入阅读

- [架构](doc/architecture.md)：静态分片、提交流程、副本恢复、订阅与部署边界。
- [行为与协议](doc/behavior.md)：确认语义、重试规则、游标、帧格式和消息字段。
- [部署与验证](doc/delivery.md)：Windows 构建、三节点集群、静态分片、组内转发和数据文件。
- [性能测量](bench/README.md)：基准工具的构建、运行和结果解读。

## 当前边界

Cipple++ 是实验项目，不承诺数据格式兼容。Raft 成员集合在部署时固定，当前不支持成员变更；分片数据库绑定规范化布局和分片 ID，布局变化后不能复用旧库。应用协议、Raft RPC 和组内转发在 Windows 上使用未加密 TCP，转发令牌也不是客户端身份认证，因此应部署在可信网络或由外部边界隔离。分片失去多数派时，发布和查询只能重试或超时，副本仍可提供已应用前缀内的订阅。

## 验证

单元与集成测试由 CTest 执行。独立进程黑盒验收会启动真实的服务端和客户端，覆盖单节点、多副本、分片、恢复和订阅行为：

```powershell
py -3 -B tests/acceptance/run_acceptance.py `
  --server build/windows-release/server/cipple_server.exe `
  --client build/windows-release/client/cipple_client.exe
```
