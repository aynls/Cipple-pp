# 构建、验证与交付

## Windows 构建

在仓库根目录打开 Visual Studio x64 开发者 PowerShell。准备 MSVC、Windows SDK、CMake 3.28+、Ninja、Git 和 Python 3 启动器 `py`。将 `VCPKG_ROOT` 指向 vcpkg 目录。首次配置会按 `vcpkg.json` 安装依赖。[NuRaft](../third_party/nuraft/UPSTREAM.md) 随源码构建。

```powershell
cmake --preset windows-release
cmake --build --preset windows-release --parallel 6
ctest --preset windows-release
py -3 -B tests/acceptance/run_acceptance.py --server build/windows-release/server/cipple_server.exe --client build/windows-release/client/cipple_client.exe
```

Release 产物位于 `build/windows-release`。调试构建使用 `windows-debug` 预设和独立目录。运行 `./scripts/demo.ps1 -SkipBuild` 可验证三节点发布、删除和重新订阅。

验收脚本在临时目录保存数据库和报告，可用 `--output` 指定目录。详见[验收说明](../tests/acceptance/REQUIRED_HOOKS.md)。

## 检查内存访问

安装 MSVC AddressSanitizer 组件后，用独立预设构建项目和依赖。不要混用常规静态库，否则可能出现 `annotate_vector` 或 `annotate_string` 链接错误。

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

CPack 生成 ZIP 和对应的 `.sha256` 文件。验证脚本校验摘要，并在临时目录编译运行包内的 [SDK 示例](../examples/sdk/main.cpp)。本地安装可执行 `cmake --install build/windows-release --prefix build/installed`。

在解压目录运行演示和验收。部署参数见[运行指南](operations.md)。

```powershell
py -3 -B scripts/demo.py --server bin/cipple_server.exe --client bin/cipple_client.exe
py -3 -B tests/acceptance/run_acceptance.py --server bin/cipple_server.exe --client bin/cipple_client.exe
```
