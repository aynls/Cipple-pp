# NuRaft 补丁

`vcpkg-configuration.json` 将这里注册为 overlay。构建时仍按根目录
`vcpkg.json` 中的基线解析其他依赖。这里的 nuraft port 来自同一版本的
Microsoft vcpkg，保留其 MIT 许可、NuRaft 3.0.0 的源码校验和及构建兼容补丁。
NuRaft 的 Apache 2.0 许可见 [LICENSE-NuRaft.txt](LICENSE-NuRaft.txt)。

Cipple++ 增加了 [bound-rpc-sessions.patch](nuraft/bound-rpc-sessions.patch)。
上游在接收新连接时没有登记活动会话，且没有从接收请求头到写完响应的期限。
补丁在接受连接时检查并登记，在断开时移除，在同一条 Asio strand 上完成收发和超时关闭。
读取请求和响应时均先检查载荷大小。上限由 `RaftNode` 传入。
主动断开或空闲超时的请求头读取失败降为警告，并按日志格式转换引用计数的类型。

[check-prevote-log.patch](nuraft/check-prevote-log.patch) 在没有 Leader 心跳时，
让投票副本在预投票阶段先比较两边最后一条日志的任期，再比较同任期的索引。
落后候选人无法通过正式投票，提前拒绝它能避免抬高任期、反复重置最新副本的选举计时器。
保留上游的追赶模式例外、正式投票和多数派规则。日志已全部压缩时沿用检查点任期。

升级 NuRaft 时，先检查上游是否提供了等价的接口。保留补丁时需同时更新 port、
校验和与两个构建目录。运行 `RaftPersistenceTest`、`raft_rpc_limits`、
`raft_stale_prevote`、`raft_empty_log_election`、`raft_failover` 和 `raft_snapshot_catchup`
检查复制批次、名额回收、换主和落后副本恢复。
不要将原版头文件与打过补丁的库混用。
