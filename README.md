# Cipple++

Cipple++ 是一个面向集群的 C++23 配置发布订阅系统。每个 `(application, key)` 只有一个当前值。应用订阅后先收到这个值或明确的缺失状态，后续通过长连接接收完整配置。连续写入可以合并，系统不承诺逐次交付中间版本。

写入和删除由分片内的 NuRaft 组提交。GET 使用 ReadIndex 提供分片内的线性一致读，不追加日志。写入支持按修改版本比对，并允许在 60 秒内用同一 UUIDv7 重试。任意副本都可提供已应用的订阅状态。订阅默认随机分散到同分片副本，读写可根据分片布局和 Leader 提示选路。客户端只在内存里维护订阅和回调成功接受的版本，进程重启后由应用重新订阅并向服务端核对。

服务端将当前状态持久化到 SQLite。常规日志压缩只记录检查点，只有落后副本缺少的日志已被回收时，才临时导出整库镜像。详见[日志压缩与副本恢复](doc/architecture.md#日志压缩与副本恢复)。

## 快速开始

已有发布包时，解压后直接在根目录运行 `./bin/cipple_server.exe 7001 demo.db`。命令行客户端位于 `./bin/cipple_client.exe`。两个程序都支持 `--help`。包内包含独立的 C++23 SDK 和 [CMake 示例](examples/sdk/main.cpp)。

从源码构建时，在 Windows x64 开发者终端准备 MSVC、Windows SDK、CMake 3.28 或更新版本、Ninja、Git 和可用的 `VCPKG_ROOT`。首次配置会按 `vcpkg.json` 的固定基线构建依赖。详见[构建与交付](doc/delivery.md)。

```powershell
cmake --preset windows-release
cmake --build --preset windows-release --parallel 6
ctest --preset windows-release
```

在第一个终端用新数据库启动单节点。旧版应用库和通信协议与本版本不兼容。

```powershell
./build/windows-release/server/cipple_server.exe 7001 demo.db
```

在第二个终端订阅一个键。新库中先输出 `Subscribed` 和 `<absent>`。按 `Ctrl+C` 可退订。

```powershell
./build/windows-release/client/cipple_client.exe 7001 subscribe demo feature
```

在第三个终端执行写入、查询和删除。

```powershell
$client = './build/windows-release/client/cipple_client.exe'
& $client --if-absent 7001 put demo feature 'mode=canary'
& $client --verbose 7001 get demo feature
& $client 7001 delete demo feature
```

`--verbose` 把版本信息写入标准错误，普通 GET 仍只输出值。若要避免覆盖别人的修改，把查询或订阅得到的 `modification revision` 传给 `--if-revision N`。过期版本返回 `Version conflict`。重新启动订阅客户端时，即使离线期间发生过多次写入，也只收到核对时的当前状态。

## 项目地图

| 目录 | 内容 |
| --- | --- |
| [common](common/) | 配置状态、写入条件、帧协议、TCP 会话和分片路由 |
| [server](server/) | Raft 状态机、SQLite 存储和按键分发 |
| [third_party/nuraft](third_party/nuraft/UPSTREAM.md) | NuRaft 3.0.0 源码、来源与本地修改记录 |
| [client](client/) | 命令行、[C++ SDK](client/src/client.hpp) 和按会话分组的订阅代理 |
| [tests](tests/) | 单元、集成和独立进程验收 |
| [bench](bench/README.md) | 编解码、提交、扇出和端到端收敛测量 |

[架构](doc/architecture.md) 说明数据如何提交、恢复和分发。[行为与协议](doc/behavior.md) 定义版本、回执和帧字段。[运行指南](doc/operations.md) 提供多副本、静态分片和转发的运行示例。

## 验证

构建完成后，使用 Python 3 启动器运行三节点演示和独立进程验收。

```powershell
./scripts/demo.ps1 -SkipBuild
py -3 -B tests/acceptance/run_acceptance.py `
  --server build/windows-release/server/cipple_server.exe `
  --client build/windows-release/client/cipple_client.exe
```

发布包可用 `cmake --build --preset windows-release --target package` 生成。用 `py -3 -B tests/acceptance/verify_package.py build/windows-release/Cipple-windows-x64-Release.zip` 校验压缩包并编译运行包内示例。

## 当前边界

Raft 成员与分片布局固定。分片失去多数派时，查询和写入只能重试或超时，订阅仍可观察该副本已应用的状态。应用、Raft 和转发连接使用普通 TCP，适合部署在可信或隔离的网络中。

每个分片默认最多保存 65,536 条当前配置，共 256 MiB。服务端限制接入连接和订阅总数，SDK 限制期望订阅和待响应请求。日志按条数或字节量压缩，SQLite 长读阻碍 WAL 回收时会暂停接收新日志。运行参数和磁盘预留见[运行指南](doc/operations.md#配置容量和节点间通信)。

客户端和集群需保持时钟同步。写请求的有效期从 UUIDv7 中的创建时间算起，超时重试不会续期。服务端拒绝过期请求，并在写入时分批清理去重记录。结果未知且窗口已过时，先用 GET 核对当前配置。详见[写入和重试](doc/behavior.md#配置与写入)。
