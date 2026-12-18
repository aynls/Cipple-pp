# 运行指南

在可信网络内运行。应用、Raft 和转发都使用明文 TCP，服务端不做用户认证或访问控制。默认应用端口只绑定回环地址。跨机部署时只向指定副本开放 Raft 端口，并允许客户端访问选定的应用端口。

以下命令在解压目录中执行。从源码构建时，将 `./bin/cipple_server.exe` 和 `./bin/cipple_client.exe` 分别替换成 `./build/windows-release/server/cipple_server.exe` 和 `./build/windows-release/client/cipple_client.exe`。

## 版本切换

使用 ReadIndex 的版本要求新建一套应用库与 Raft 库。旧版 Raft 日志可能包含 GET，新版不再重放这类条目。Raft 库格式为 4，副本间标识为 `Cipple++/3`，同一分片的副本需要一同更新。请保留旧库，使用新的数据库路径启动。

## 客户端

用 `--verbose` 查看版本。GET 和订阅打印观察版本，存在值时也打印修改版本。PUT 和 DELETE 成功时打印提交版本。版本信息写入标准错误，成功写入仍在标准输出打印 `OK`。

```powershell
$client = './bin/cipple_client.exe'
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

订阅推送的发送窗口取一个最大帧（16 MiB 加 4 字节）和共享额度一半中的较小值。队列为空时可以发出一个超过窗口的帧。已有数据排队且加入下一帧会超出窗口时，服务端等发送队列清空后再核对这些键。多个大配置可以分批送达。收发仍受共享额度和单连接队列的硬限制，接收、普通响应或直接推送在这些限制下无法分配空间时会关闭对应连接。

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

## 三节点示例

三个副本中有两个在线且相互可达就有机会选主、提交。双节点必须两台都可用才能提交。失去多数派后，某笔超时的写入仍可能在恢复时生效。此时按原请求 ID 重试，过期后先查询确认。

单节点省略 `--peers` 和 `--raft-port` 即可运行，默认节点 ID 为 1。非分片多机部署用 `--bind` 选择应用监听地址，用 `--raft-port` 指定节点间端口。绑定地址无法作为其他节点可访问的单播 IPv4 时，用 `--raft-host` 声明 Raft 地址。每个节点的 ID 和 Raft 端点在组内须唯一。分片表和 Raft 成员都使用单播 IPv4 数字地址和 1 至 65535 的端口。只有无需建立复制连接的单节点可以将本地 Raft 端口设为 0。多节点默认使用 125 毫秒心跳和 1000 至 1800 毫秒选举超时。

运行 `py -3 -B scripts/demo.py --server bin/cipple_server.exe --client bin/cipple_client.exe` 可验证三节点发布、离线删除和重新订阅。手动启动时，三个命令各在一个终端运行。应用端口为 7001 至 7003，节点间 Raft 端口为 7101 至 7103。`--peers` 只列其他成员，指定该选项时也要给出 `--raft-port`。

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

分组对小值和单个组员也生效。候选人优先加入已有组，缺少空位才担任队长。只接收的客户端先逐个寻找有空位的副本，找不到可用队长时选择允许直连的副本，后续重连才重新分组。要让队长宕机后有人接替，请让多个客户端启用 `--relay-port`。健康组员只在入组和主动读写时访问副本。

组员断开后随机等待约 0.1 到 1.12 秒，再向副本申请入组。队长失去上游时保留下游，尝试在 5 秒内恢复身份和订阅，超时解散组。为入组、主动读写和集中重连留出服务端连接余量。队长的不同键总数受 SDK 的 `max_subscriptions` 和上游每连接限额约束。

在专用测试库上运行 `cipple_bench group --server 127.0.0.1:7001 --subs 51 --slots 16 --ops 20`，再用 `--slots 0` 对比直连。工具顺序接入真实 SDK，覆盖 `bench/group-bench`，统计每次写入到写成功且全员收到的耗时。`subscription_sources` 统计不同订阅对端地址，直连同一副本时为 1，不能据此推算 TCP 连接数。

## 数据文件

各节点与客户端使用同一版本。应用表结构和副本传输格式已变更，请用新数据库启动实验。

每个节点长期保存应用库 `<database>` 和日志库 `<database>.raft`。运行时独占 `<database>.raft.lock`。只有空库才会初始化，建表和写入节点身份在日志库的同一事务中完成。两库共享一个本地标识。启动时还会检查日志索引、任期和压缩边界。发现文件错配、缺表或日志缺口时，先核对文件来源，再恢复同一节点同一时刻的完整备份。正常压缩只更新检查点，单节点无需生成整库镜像。

仅在副本落后到日志无法补齐时，才会用到以下临时文件。文件名以 `<database>` 为前缀。

| 后缀 | 用途和清理时机 |
| --- | --- |
| `.snapshot.outgoing` | 发送方按需导出的 SQLite 镜像。最后一次传输释放后删除，准备好后 5 秒无人领取也会删除。 |
| `.snapshot.pending` | 接收方正在写入的镜像。连续 5 秒未收到后续分块，或节点正常退出时，清理未完成的传输。 |
| `.snapshot.pending.done` | 完整镜像的校验信息，由 `.snapshot.pending.done.tmp` 刷盘后原子改名。安装成功后先删标记再删镜像。 |

进程意外退出时，重启会清理未完成的临时文件，核验并继续安装带完成标记的镜像。带标记的镜像缺失或损坏时，节点会拒绝启动。备份前请停机，一起保存应用库、Raft 库、SQLite WAL 等关联文件，以及仍存在的 `.snapshot.pending` 和 `.snapshot.pending.done`。恢复时为临时镜像预留整库大小的空间，SQLite 空闲页也可能计入文件长度。镜像导出每 512 页检查一次 30 秒的复制期限，超时后释放读事务并等待下一次请求。

客户端不创建订阅数据库。进程重启时，应用重新登记所需的键和回调，SDK 从服务端核对当前值。服务端不可达期间，新进程无法从 SDK 获得配置。

## 磁盘空间与长读

容量参数只覆盖当前配置。安排磁盘时，还要考虑表和索引、有效期内的去重结果、Raft 日志、两库的 WAL、恢复用的临时镜像和安装事务。删除和压缩后，SQLite 会回收空闲页，文件长度可能等到检查点后才变小。

两库分别在 WAL 约达到 64 MiB 时尝试截断。若出现 `Pausing new Raft entries`，先结束长期持有旧视图的查询或备份。解除阻塞后，新请求会触发恢复，通常无需重启。失去多数派时，查询和写入可能超时，订阅仍能观察本副本已经应用的状态。

重用 WAL 时的目标保留大小为 4 MiB。64 MiB 是回压阈值，实际占用会受到在途事务、复制批次和镜像安装影响。不要在运行中手工删除 WAL、日志行或恢复标记。
