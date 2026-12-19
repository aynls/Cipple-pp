# 运行指南

仅在可信网络部署。应用、Raft 和转发连接都使用明文 TCP，服务端不提供身份认证或访问控制。默认应用端口只绑定回环地址。跨机部署时，只向同组副本开放 Raft 端口。

以下命令从解压目录运行。从源码构建时，将服务端和客户端的 `./bin/` 分别换成 `./build/windows-release/server/` 和 `./build/windows-release/client/`。

## 单节点

在第一个终端启动服务端，保留该进程。在第二个终端执行下节的客户端命令。

```powershell
./bin/cipple_server.exe 7001 demo.db
```

从旧版迁移时请保留原库，使用新路径建库，并同时升级同一分片的所有副本。当前 Raft 库格式为 4，副本协议为 `Cipple++/3`，无法重放旧日志中的 GET。

## 客户端

`--verbose` 将版本信息写入标准错误。GET 和订阅返回观察版本，键存在时还返回修改版本。写入成功时，标准输出为 `OK`。

```powershell
$client = './bin/cipple_client.exe'
& $client --verbose --if-absent 7001 put demo feature 'mode=canary'
& $client --verbose 7001 get demo feature
```

条件写入使用修改版本（`modification revision`）。将下例中的 `12` 换成刚查到的版本。

```powershell
& $client --verbose --if-revision 12 7001 put demo feature 'mode=production'
```

订阅当前值和后续更新，按 Ctrl+C 退出。

```powershell
& $client 7001 subscribe demo feature
```

### 写入失败与重试

| 情况 | 操作 |
| --- | --- |
| `Version conflict` | 重新读取当前值和修改版本，再决定是否覆盖。 |
| 写入超时，结果未知 | 在原 ID 创建后的 60 秒内，用 `--request-id` 和原参数重试。 |
| `Write request expired` | 原写入可能已提交。先 GET 核对，再决定是否发起新写入。 |
| `Invalid write timestamp` | 检查 UUIDv7 和各节点时钟。客户端时间最多可超前 5 秒，落后会缩短重试窗口。 |

`--verbose` 显示 `Write request ID`。写入结果未知时，CLI 也会输出原 ID。请求默认等待 10 秒。修改 `--timeout-ms` 或重连不会延长[写入有效期](behavior.md#配置与写入)。

### 订阅连接

用 `--heartbeat-ms` 调整心跳间隔（默认 5 秒），应小于服务端空闲期限并留出网络延迟余量。连续三个间隔收不到完整消息时，客户端重连并恢复订阅。

`--unsubscribe-after N` 在成功处理 N 个状态后退订，首次收到的缺失状态也计数。N 为 0 时注册后立即退订。`--timeout-ms` 控制请求和首次注册的等待期限，包含等待副本空出订阅名额的时间。已注册的订阅会持续运行。

## 三节点示例

三副本集群至少需要两个副本在线且互通才能提交。两个副本的集群必须同时在线。失去多数派时，按[写入失败与重试](#写入失败与重试)处理超时请求。

单节点省略 `--peers` 和 `--raft-port` 即可运行，默认节点 ID 为 1。非分片多机部署用 `--bind` 选择应用监听地址，用 `--raft-port` 指定节点间端口。绑定地址无法作为其他节点可访问的单播 IPv4 时，用 `--raft-host` 声明 Raft 地址。每个节点的 ID 和 Raft 端点在组内须唯一。分片表和 Raft 成员都使用单播 IPv4 数字地址和 1 至 65535 的端口。只有无需建立复制连接的单节点可以将本地 Raft 端口设为 0。多节点默认使用 125 毫秒心跳和 1000 至 1800 毫秒选举超时。

在三个终端分别运行下列命令。应用端口为 7001～7003，Raft 端口为 7101～7103。`--peers` 只列其他成员。

```powershell
./bin/cipple_server.exe 7001 replica-1.db --id 1 --raft-port 7101 --peers '2@127.0.0.1:7102,3@127.0.0.1:7103'
./bin/cipple_server.exe 7002 replica-2.db --id 2 --raft-port 7102 --peers '1@127.0.0.1:7101,3@127.0.0.1:7103'
./bin/cipple_server.exe 7003 replica-3.db --id 3 --raft-port 7103 --peers '1@127.0.0.1:7101,2@127.0.0.1:7102'
```

客户端命令使用应用端口。订阅默认使用 `--selector random`，独立打乱同一分片的端点列表。可用 `--selector ordered` 固定首选副本，或用 `--selector hash` 按键选择起点。相同热门键使用 hash 会集中到同一副本。

命令行 GET、PUT、DELETE 默认从列表首项开始。`--shards` 提供成员 ID 映射，可按 Follower 的提示直接尝试 Leader。普通地址列表没有 ID 映射，按顺序重试。客户端始终只连接给定的副本地址。

```powershell
./bin/cipple_client.exe '127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003' put demo feature 'mode=canary'
```

## 静态分片示例

所有副本和客户端使用同一份分片表。每行依次填写分片 ID、片内成员 ID、应用端点和 Raft 端点，以空白分隔。`#` 之后是注释。分片 ID 可以从 0 开始，成员 ID 从 1 开始且在片内唯一，端点在整份表中唯一，端点使用单播 IPv4 和正端口。客户端和服务端都按应用名和键的字节计算路由。将以下内容保存为 `shards.txt`。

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
./bin/cipple_server.exe 7001 s7-n1.db --shards shards.txt --shard-id 7 --id 1
./bin/cipple_server.exe 7011 s19-n1.db --shards shards.txt --shard-id 19 --id 1
```

客户端提供 `--shards` 后省略端点参数，命令直接跟在选项之后。以下两个键分别由分片 7 和分片 19 管理。

```powershell
./bin/cipple_client.exe --shards shards.txt put sharding item1 'served by shard 7'
./bin/cipple_client.exe --shards shards.txt put sharding item0 'served by shard 19'
./bin/cipple_client.exe --shards shards.txt subscribe sharding item1
```

每个分片副本使用独立的新数据库。数据库绑定规范化布局和分片 ID，布局或分片 ID 变化后旧库会拒绝启动。

## 订阅组内转发

默认订阅直接从服务端获取状态。在可信内网中，组员可用 `--relay-member` 接收单跳转发，候选队长用 `--relay-port` 监听，端口 0 表示自动分配。`--relay-slots` 要求指定 `--relay-port`，默认 16，允许 1 到 64。服务端将队长会话的对端地址发给组员，该地址上的监听端口必须可达。

在不同终端启动这些订阅，让它们连接同一副本。

```powershell
./bin/cipple_client.exe --relay-port 7200 127.0.0.1:7001 subscribe demo feature
./bin/cipple_client.exe --relay-member 127.0.0.1:7001 subscribe demo feature
./bin/cipple_client.exe --relay-member 127.0.0.1:7001 subscribe demo feature
```

候选人优先加入已有组，没有空位时才担任队长。只接收的客户端找不到队长时回退到直连，重连时再申请入组。要支持队长故障接替，请让多个客户端启用 `--relay-port`。

组员断开后随机等待约 0.1 到 1.12 秒，再向副本申请入组。队长失去上游时保留下游，尝试在 5 秒内恢复身份和订阅，超时解散组。为入组、主动读写和集中重连留出服务端连接余量。队长的不同键总数受 SDK 的 `max_subscriptions` 和上游每连接限额约束。

## 连接和订阅限额

每个服务端进程独立设置以下参数。客户端的待响应请求、期望订阅和转发额度见 [SDK 调用和资源](behavior.md#sdk-调用和资源)。

| 服务端选项 | 默认值 | 作用 |
|---|---:|---|
| `--max-connections` | 1024 | 应用连接数达到上限时关闭新接入的套接字 |
| `--max-subscriptions-per-connection` | 256 | 限制一条连接订阅的不同键数量 |
| `--max-subscriptions` | 16384 | 限制副本的订阅总数，同一键在不同连接上分别计数 |
| `--max-subscription-key-bytes` | 1024 | 应用名与键的原始字节数之和，参数最大为 16 MiB |
| `--max-buffer-bytes` | 268435456 | 全部应用连接共享的收发缓冲区额度，默认 256 MiB |
| `--idle-timeout-ms` | 15000 | 收到上一条完整有效消息后允许的静默时间，首条消息从接入时起算 |

分组接入有额外的软限制，仅在处理 `JoinRequest` 时检查。当前引导连接以外的连接数或共享缓冲用量达到上限的 90%（向上取整）时返回暂忙。订阅总额达到 90% 时只允许加入已有空位的队长，使相同键仍能复用订阅。普通直连和已建立会话继续受原有硬限制约束。

- `--join-max-lag` 默认 256。副本已知的提交索引与本机应用索引相差超过该条数时暂停接纳。0 表示不允许有已知差距。失联的副本无法据此得知最新提交位置。
- `--join-push-bytes-per-second` 默认 0，关闭此项检查。设置后，在约一秒的计数窗口内，成功排入发送队列的推送字节数达到该值时暂停接纳，窗口更新后重新计算。共享帧按接收连接分别计费。此项不限制已有连接的发送速率。

满额时仍可替换本连接已登记的键。副本订阅总额或客户端待响应请求额度暂时耗尽时，SDK 在原连接上轮流重试等待中的键。单连接订阅数超限则要先退订或调整限额。各状态见[订阅与恢复](behavior.md#订阅与恢复)。

单帧正文最多 16 MiB。单连接的发送队列最多容纳两个最大帧的字节数，包含长度前缀和正在发送的帧。共享额度计算正在接收的正文和排队、在途的编码帧，共享帧只计一次。共享额度不涵盖解码对象、系统套接字缓冲区、Raft 或 SQLite 的内存。

推送窗口取一个最大帧与共享额度一半中的较小值。空队列允许一个超出窗口的帧，否则推送会等队列清空后重新核对。触及硬限制且无法分配缓冲时，服务端关闭对应连接。

## 配置容量和节点间通信

| 服务端选项 | 默认值 | 生效范围 |
| --- | ---: | --- |
| `--max-configurations` | 65536 | 一个分片当前存在的键数 |
| `--max-configuration-bytes` | 268435456 | 一个分片所有当前记录的应用名、键、值的字节总和，默认 256 MiB |
| `--max-raft-connections` | 8 与两倍成员数中的较大值 | 该副本的 Raft 入站连接，至少可容纳其余每个成员各一条 |
| `--raft-rpc-timeout-ms` | 15000 | 从等待读取 Raft 请求头到响应写完的期限，包含空闲与半帧 |
| `--snapshot-distance` | 256 | 已应用的日志条数达到该值时尝试压缩，累计载荷达 32 MiB 也会触发 |

各项均须为正。前两项在建库时固定，同一分片所有成员必须一致。节点通过 RPC 摘要比对布局、成员和限额。遇到 `Rejected Raft peer` 时，核对所有成员的启动参数和软件版本。不同成员可以设置不同的连接限额、超时与检查点距离。

收到 `Configuration capacity exceeded` 后，先删除不用的键或缩小较大的值，再使用新请求 ID 写入。原 ID 在有效期内会得到原来的拒绝结果。可以用短时只读查询检查当前用量，避免把读事务长期保持在旧版本。

```sql
SELECT configuration_count, max_configurations, configuration_bytes, max_configuration_bytes
FROM raft_state WHERE id = 1;
```

## 数据文件

每个副本独占应用库 `<database>`、日志库 `<database>.raft` 和运行锁 `<database>.raft.lock`。两库共享本地标识。遇到文件错配、缺表或日志缺口时，核对文件来源，恢复同一节点同一时刻的完整备份。

仅在副本落后到日志无法补齐时，才会用到以下临时文件。文件名以 `<database>` 为前缀。

| 后缀 | 用途和清理时机 |
| --- | --- |
| `.snapshot.outgoing` | 发送方按需导出的 SQLite 镜像。最后一次传输释放后删除，准备好后 5 秒无人领取也会删除。 |
| `.snapshot.pending` | 接收方正在写入的镜像。连续 5 秒未收到后续分块，或节点正常退出时，清理未完成的传输。 |
| `.snapshot.pending.done` | 完整镜像的校验信息，由 `.snapshot.pending.done.tmp` 刷盘后原子改名。安装成功后先删标记再删镜像。 |

**备份前先停机。** 一起保存应用库、Raft 库、SQLite WAL 和尚存的 `.snapshot.pending`、`.snapshot.pending.done`。重启时节点会清理未完成的传输，继续安装有完成标记的镜像。如果带标记的镜像缺失或损坏，节点会拒绝启动。

客户端不保存本地订阅库。进程重启后由应用重新订阅，服务端不可达时无法从 SDK 获取初始值。

## 磁盘空间与长读

容量参数只覆盖当前配置。安排磁盘时，还要考虑表和索引、有效期内的去重结果、Raft 日志、两库的 WAL、恢复用的临时镜像和安装事务。删除和压缩后，SQLite 会回收空闲页，文件长度可能等到检查点后才变小。

两库分别在 WAL 约达到 64 MiB 时尝试截断。若出现 `Pausing new Raft entries`，先结束长期持有旧视图的查询或备份。解除阻塞后，新请求会触发恢复，通常无需重启。失去多数派时，查询和写入可能超时，订阅仍能观察本副本已经应用的状态。

重用 WAL 时的目标保留大小为 4 MiB。64 MiB 是回压阈值，实际占用会受到在途事务、复制批次和镜像安装影响。不要在运行中手工删除 WAL、日志行或恢复标记。
