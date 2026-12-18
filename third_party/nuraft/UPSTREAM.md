# NuRaft 3.0.0

本目录来自 [eBay/NuRaft v3.0.0](https://github.com/eBay/NuRaft/tree/v3.0.0)。
原始导入为 `747ddbd`，上游许可为 Apache 2.0，见 `LICENSE`。
[源码归档](https://codeload.github.com/eBay/NuRaft/tar.gz/refs/tags/v3.0.0) 的 SHA-512 为
`16baaa9921228c48bfee2aa795b0c644228ceeae32430d2782593dd8087978359edcf47e17e551fbf475df22b127097d8d149fc0996c9ade7b5ae7bafd183f62`。

Cipple++ 通过 CMake 子目录构建静态库。独立版 Asio 由 vcpkg 提供。
以下修改已经合入源码，构建时无需再应用补丁。

- `6aad849` 将 [Microsoft vcpkg 的兼容性补丁](https://github.com/microsoft/vcpkg/blob/9eec002df1cd109f8f104cd966a763daf9751489/ports/nuraft/fix-build-compatibility-issues.patch) 应用于 `CMakeLists.txt` 和 `src/tracer.hxx`，许可见 `LICENSE-vcpkg.txt`。
- `30a4132` 修改 `include/libnuraft/asio_service_options.hxx` 和 `src/asio_service.cxx`，限制 RPC 会话数量、时长及载荷大小。
- `b1107db` 修改 `src/handle_vote.cxx`，拒绝日志落后节点的预投票请求。

上游在接收新连接时没有登记活动会话，且没有从接收请求头到写完响应的期限。
补丁在接受连接时检查并登记，在断开时移除，在同一条 Asio strand 上完成收发和超时关闭。
读取请求和响应时均先检查载荷大小。上限由 `RaftNode` 传入。
主动断开或空闲超时的请求头读取失败降为警告，并按日志格式转换引用计数的类型。

在没有 Leader 心跳时，
让投票副本在预投票阶段先比较两边最后一条日志的任期，再比较同任期的索引。
落后候选人无法通过正式投票，提前拒绝它能避免抬高任期、反复重置最新副本的选举计时器。
保留上游的追赶模式例外、正式投票和多数派规则。日志已全部压缩时沿用检查点任期。

升级时先核对上游是否已包含等价修复，再更新归档校验和与修改记录。
运行 `RaftPersistenceTest`、`raft_rpc_limits`、
`raft_stale_prevote`、`raft_empty_log_election`、`raft_failover` 和 `raft_snapshot_catchup`
检查复制批次、名额回收、换主和落后副本恢复。
不要将原版头文件与打过补丁的库混用。

## Cipple++ ReadIndex 扩展

`raft_server.hxx`、`handle_append_entries.cxx` 和 `raft_server.cxx` 增加阻塞式
`read_index(deadline)`。仅支持项目的固定成员、标准多数派和单个在途读批次。
发送 AppendEntries 时将本轮确认绑定到该 RPC 的回调，无需更改线上消息。
返回 0 表示重试。调用方负责在读取前等待本地状态机应用到返回的索引。
