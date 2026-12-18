# 构建、验证与交付

## Windows 构建

在 x64 的 MSVC 开发者 PowerShell 中准备 Windows SDK、CMake 3.28 或更新版本、Ninja、Git 和 Windows Python 3 启动器 `py`。把 `VCPKG_ROOT` 指向能读取 `vcpkg.json` 固定基线的 vcpkg 目录。首次配置时会构建静态依赖。[NuRaft 源码](../third_party/nuraft/UPSTREAM.md) 随仓库提供，由 CMake 直接编译。vcpkg 提供独立版 Asio 和其他依赖。切换到本版本时请从新的构建目录开始。调试构建使用 `windows-debug` 预设，产物位于 `build/windows-debug`。

如果 vcpkg 下载构建工具失败，先检查输出中的首个下载错误和代理设置，再检查本机已有的 7-Zip、CMake 和 Ninja 是否在 `PATH` 中。若本机有与清单基线一致的独立 vcpkg，可将 `VCPKG_ROOT` 指向它并使用新构建目录配置。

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

## 检查内存访问

如果已安装 MSVC 的 AddressSanitizer 组件，在同一个开发者终端中执行以下命令。预设使用独立的 `build/windows-asan` 构建目录，为项目和 NuRaft 一同启用检测，并通过[专用的 vcpkg triplet](../cmake/triplets/x64-windows-static-asan.cmake) 为 SQLite 和 GoogleTest 启用检测。复用常规静态库可能触发 MSVC 的 `annotate_vector` 或 `annotate_string` 链接错误。

```powershell
cmake --preset windows-asan
cmake --build --preset windows-asan --parallel 6
ctest --preset windows-asan
py -3 -B tests/acceptance/run_acceptance.py --server build/windows-asan/server/cipple_server.exe --client build/windows-asan/client/cipple_client.exe
```

运行时需要开发者终端能找到 ASan 运行库。该构建用于诊断，交付时使用下节的 Release 包。

## 发布 Windows x64 版本

```powershell
cmake --build --preset windows-release --target package --parallel 6
py -3 -B tests/acceptance/verify_package.py build/windows-release/Cipple-windows-x64-Release.zip
```

CPack 在构建目录生成 ZIP 和同名的 `.zip.sha256`。验证脚本核对摘要，把压缩包解到临时目录，清除子进程里的 vcpkg 和 CMake 环境变量，再编译并运行 [SDK 示例](../examples/sdk/main.cpp)。无需把构建目录加入 PATH。

也可以直接执行 `cmake --install build/windows-release --prefix build/installed`。交付包内的程序、SDK、头文件、文档、演示和验收脚本均使用相对路径。发布时让使用者从解压目录的 README 开始。部署参数和多节点操作见[运行指南](operations.md)。

## 再现与验收

在源码目录运行 `./scripts/demo.ps1 -SkipBuild` 可快速检查三节点发布、删除和重新订阅。对已解压的产物进行完整验收时，切换到解压目录执行以下命令。

```powershell
py -3 -B scripts/demo.py --server bin/cipple_server.exe --client bin/cipple_client.exe
py -3 -B tests/acceptance/run_acceptance.py --server bin/cipple_server.exe --client bin/cipple_client.exe
```

演示和验收各自创建临时目录并打印路径。每次运行都会保留数据库和报告供分析，压测和重复验收结束后可按需清理这些独立目录。
