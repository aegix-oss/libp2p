# M3 接入与验证

M3 在共享 UDP 上完成候选协商、双向验证和通道交付。按 PeerId 管理多条连接时，链接 `P2P::p2p` 并参考 [PeerConn 示例](../examples/peer_conn/main.cc)。要独立持有通道时，链接 `P2P::agent` 并参考 [Agent 示例](../examples/p2p_punch/main.cc)。两者都可包含 `<p2p.h>`。

完整路线见 [源码学习目录](analysis/README.md)。如果只需接入应用，可直接看 [013 PeerConn](analysis/013-peer_conn_cn.md)。

## M3 源码学习顺序

基础篇按 [000 打洞原理](analysis/000-stun_and_udp_hole_punching_cn.md) → [001 共享 UDP](analysis/001-shared_udp_socket_cn.md) → [002 STUN Binding](analysis/002-stun_cn.md) → [003 NAT 检测](analysis/003-nat_detection_cn.md) 阅读。先弄清单次映射观测，再理解多次观测怎样形成 NAT 分类。

进入 M3 后，先掌握端口、校验和信令，再从一条直连路径扩展到多条路径并发，最后看任务如何向上层交付通道。运行时的断点顺序见[完整目录第二遍阅读](analysis/README.md)。

| 顺序 | 源码分析 | 阅读目标 | 框架图与专题图 |
|---|---|---| --- |
| 004 | [候选配对与 Socket 管理](analysis/004-candidates_and_sockets_cn.md) | 区分两个直连 Socket 和独立的映射 Socket，追踪映射、发送缓冲区与关闭事件。 | [框架](analysis/figures/004-socket_pool-architecture.svg) · [端口与候选映射](analysis/figures/004-socket_pool.svg) |
| 005 | [控制报文与 ConnectivityCheck](analysis/005-punch_validator_cn.md) | 逐字节解读 66 字节报文，推演端口变化后的 Ack 校验。 | [框架](analysis/figures/005-punch_validator-architecture.svg) · [双向验证状态](analysis/figures/005-punch_validator.svg) |
| 006 | [信令编解码与消息路由](analysis/006-signalling_codec_cn.md) | 区分帧接收、身份检查、入队和应答匹配。 | 文内流程图 |
| 007 | [信令协商与双发起仲裁](analysis/007-traversal_signaling_cn.md) | 区分本地 ID 和线上 ID，分析候选配对、授权及重复请求。 | [框架](analysis/figures/007-traversal_signaling-architecture.svg) · [信令分支](analysis/figures/007-traversal_signaling.svg) |
| 008 | [单路径直连](analysis/008-direct_connector_cn.md) | 只使用一个 Host 候选，跟踪 Gather、Probe 和双向验证。 | 文内时序图 |
| 009 | [三种打洞算法与多轮尝试](analysis/009-punch_algorithms_cn.md) | 推演端口预测、映射租约、Busy 退避和轮次编号。 | 文内流程图 |
| 010 | [主动打洞、响应与直连](analysis/010-punch_branches_cn.md) | 跟踪探测组、回复组、监听池和最终确认。 | [框架](analysis/figures/010-punch_branches-architecture.svg) · [任务组生命周期](analysis/figures/010-punch_branches.svg) |
| 011 | [通道交付、取消与资源排空](analysis/011-traversal_lifecycle_cn.md) | 用 LostConfirm 和 CancelPublish 追踪早到包、一次终态和停机顺序。 | [框架](analysis/figures/011-traversal_lifecycle-architecture.svg) · [发布与回滚](analysis/figures/011-traversal_lifecycle.svg) |
| 012 | [从 Agent::Connect 到双端收发](analysis/012-agent_cn.md) | 从示例追踪连接受理、状态回调和通道所有权。 | [框架](analysis/figures/012-agent-architecture.svg) · [控制与数据通路](analysis/figures/012-agent.svg) |
| 013 | [PeerConn 与多对端管理](analysis/013-peer_conn_cn.md) | 区分连接、重连、断开和整机停机。 | [节点架构](figures/architecture_cn.svg) |

## 用故障场景串读 M3

下表将断点推演与 [M3 集成测试](../tests/m3.cc)、[PeerConn 测试](../tests/peer_conn.cc)、[信令测试](../tests/signalling.cc) 对照。

| 从现象入手 | 顺着调用链观察 | 测试或推演 |
|---|---|---|
| 双方候选编号相同，本地端口编号却不同 | [004](analysis/004-candidates_and_sockets_cn.md) 的 AnswerOffer → FindPair → SocketPool::Find | 双栈配对推演，PoolLifecycle |
| 已收到首个 Probe，却没有立刻回 Ack | [005](analysis/005-punch_validator_cn.md) 的 Observe → Serve → Activate → OnProbe | 早到包推演，Codec |
| 接收帧成功却没有唤醒请求 | [006](analysis/006-signalling_codec_cn.md) 的 ClassifySignal → Deliver | 请求号推演，FrameFailure |
| A 发起连接，B 却先申请监听器 | [007](analysis/007-traversal_signaling_cn.md) 的 Select → AnswerOffer → Receive | ReverseCone |
| 收到协商应答，仍然不能发送业务数据 | [008](analysis/008-direct_connector_cn.md) 的 Gather → Probe → verified | Direct、OneWay |
| pair_id 从 10 变成 18 | [009](analysis/009-punch_algorithms_cn.md) 的 Pair → Index → Attempt | PredictedPaths |
| 应答丢失，服务端没有再次分配端口 | [010](analysis/010-punch_branches_cn.md) 的 Receive → IsRetry → Serve | Case::Cone、RequestBoundaries |
| Agent 已停止，底层端口仍未关闭 | [011](analysis/011-traversal_lifecycle_cn.md) 的 CollectExpired → 通道关闭 → socket_closed | SharedListener |
| 当前没有活动连接，Connect 仍返回忙 | [012](analysis/012-agent_cn.md) 的 Full → Prune → Run | 历史容量边界推演 |
| 旧发送任务在重连后才启动 | [013](analysis/013-peer_conn_cn.md) 的 async_send_batch → SendPackets | p2p_peer_conn |

## 构建与运行

在仓库根目录使用已有的 Windows 构建目录。首次配置时启用 `BUILD_TESTING`、`BASE_ENABLE_COROUTINES` 和 `P2P_BUILD_EXAMPLES`。

```powershell
cmake --build build --config Debug --parallel 6
ctest --test-dir build -C Debug --output-on-failure
ctest --test-dir build -C Debug -R '^(p2p_m3|p2p_peer_conn|p2p_signalling_test)$' --output-on-failure
```

## 查看日志

双端示例默认输出 Info 及以上级别的日志。在项目根目录执行以下命令可同时查看 Debug 日志。

```powershell
.\build\examples\Debug\p2p_punch_example.exe --debug
```

库沿用应用通过 `base::SetLogger` 安装的日志器。应用应在启动执行器前完成安装。未配置日志器时，库不会自行创建控制台或文件输出。

| 级别 | 记录内容 |
|---|---|
| Debug | 连接受理检查、候选收集、角色切换和候选对选择 |
| Info | 对象构造与析构、Agent 启停、NAT 检测开始与结束、候选 Socket 打开、SocketPool 停止与排空、打洞开始、连接成功或取消、通道 ID、耗时及发送统计 |
| Warning | 连接失败及限频的候选绑定、报文发送失败 |
| Error | 无法启动的配置、随机数生成失败、接收错误和通道创建失败 |

用 `tx` 关联同一端的事务日志，按 `role` 区分发起方和响应方。同时发起时，本地事务 ID 可能与协商后的 `wire_tx` 不同。日志不记录会话令牌、挑战值或业务报文。

## 从连接到交付（Agent 接口）

1. 在同一执行器创建 [Agent](../p2p/agent/agent.h)。配置非空 PeerId 和一到两个具体本机 IP。每笔事务使用临时端口。仅启用 Cone 时必须提供本机 IPv4 地址和至少一个已解析的 IPv4 STUN 地址。
2. 在 `Start` 前注册回调和发送入口。结构化信令可使用 `HandleTraversalMessage`，字节信令使用 `signalling().ReceiveFrame`。两者均需传入认证取得的对端身份。帧发送失败按 `SendId` 关联，见 [006](analysis/006-signalling_codec_cn.md)。未设置 `on_incoming` 时默认拒绝入站，`allow_candidate` 限制探测目标。
3. `Connect` 同步返回本地事务 ID 或错误。两端同时发起时由 PeerId 字节序较小的一方主导，另一方沿用自己的本地取消 ID。主动取消报告 `kCancelled`，停止时仍在运行的事务报告 `kStopped`。
4. [NatCollector](../p2p/nat/nat_collector.cc) 使用独立临时端口在后台采样。GetNatInfo 立即返回快照，DetectNat 请求刷新。切网时调用 NotifyNetworkChanged 使旧样本、旧监听器和未交付事务失效。NegotiateTraversal 交换直连候选和能力。两端以相同顺序调用 PunchPolicy::Select，确定打洞主动方。
5. 直连和普通打洞各自调度重传。普通打洞主动方向对端内置的 `PunchServer` 请求监听端口，然后在自己的新 Socket 上获取映射。每个 `CandidatePair` 的 [ConnectivityCheck](../p2p/core/handshake.cc) 负责生成本方挑战、记录对端地址和校验探测结果。只有收到对端的有效挑战和本方挑战的正确回显，`check.verified()` 才返回 `true`。首次观测到同一 IP 的不同端口时，重新授权并清除旧端口的确认记录。[事务](../p2p/agent/traversal_task.cc) 在 Confirm 或 ConfirmAck 发出前创建路由，保证首批业务包可按预算暂存。确认重传复用已选路径。
6. 成功回调移动保存 `channel` 和 `socket_closed`。允许先等待 `Agent::async_stop()` 并销毁 Agent，再继续使用通道。结束时先对所有通道执行 `async_close()` 并释放，再统一等待 `socket_closed`。多个通道可以共用一个监听端口，最后停止执行器。

## 协程、时钟与资源

[Context](../p2p/core/context.h) 由 `TraversalTask::Execute` 创建，供直连和打洞共用。[PunchContext](../p2p/punch/punch_context.h) 在 `RunPunch` 中补充信令、映射和激活回调。每个任务持有自己的 PunchConnector，管理器共享监听池与对称锁。

`TraversalTask::Run` 使用 `anyOf` 同时等待 `Execute` 完成、中止事件和事务截止时间。`Execute` 依次等待候选收集、协商和打洞。协商阶段收到有效响应或同时发起导致角色改变时，`PunchSignaling` 的 `Pending::ready` 唤醒等待方。无响应时才按 100 毫秒间隔重发请求。

`TraversalTask::Execute` 并发启动直连探测和获准的 `RunPunch`。后者由 Connector 根据主动方选择客户端或响应流程。批次完成后仍需 UDP 验证。候选获胜时按实际使用的方法填充连接结果。

[SocketPool](../p2p/socket_pool/socket_pool.h) 提供两个协程入口。

- `co_await pool.async_send(id, socket, to, bytes)` 校验事务、Socket 和地址族，再调用共享 Socket 的 `async_send`。编码数组留在调用方的协程帧中，发送完成或取消排空前不能释放或修改。统计中的 `sent_packets` 计入成功完成的打洞发送。
- `co_await pool.async_stop(winner)` 释放池中所有引用并等待独占且未交付的 Socket 关闭。缓存或其他事务仍持有的监听器不阻塞本次排空。未选中任何候选时省略参数。获胜 Socket 由业务通道继续持有。

接收仍用同步回调解析借用的报文。Ack 和 ConfirmAck 的发送只传递已解析的值和候选对引用。事务的探测组和回复组都通过 `base::coro::RunTaskGroup` 启动，分别管理不同的生命周期。

- `TraversalTask::Execute` 的 `probes` 组负责并行探测。发起方收到双向验证事件、响应方收到确认完成事件后，各自调用 `probes.Cancel()`。等待子任务退出后，发起方再锁定候选对。最后一批探测包发完时，响应方仍要等到确认完成。
- `TraversalTask::Run` 的 `replies` 组负责 Ack 和 ConfirmAck。收到包时同步解析，通过 `replies.Spawn` 发送回复。事务结束时先注销接收回调，再调用 `replies.Cancel()`，等任务组退出后才移交通道或释放资源。交付后的确认补答直接使用获胜 Socket 的协程接口。

事务发起方为直连分配奇数 `pair_id`，打洞主动方为映射分配偶数 `pair_id`，响应方匹配候选后沿用该 ID。双方用 `FindPair(pair_id)` 查找候选对。两端的 `candidate_pairs` 排序可能不同，`selected_pair_index` 只用于访问本地容器，不随信令或 UDP 报文发送。

所有时刻取自 `base::Clock::Get()->Now()`，用 `base::Timestamp` 记录截止时间，用 `base::TimeDelta` 表示时间间隔。默认连接期限为 5 秒，覆盖候选收集、信令、探测及确认。提示的有效期从本地事务开始计算。默认并发上限为 8，同一远端只允许一笔活动事务。短期确认处理器弱引用 Socket，最长保留 30 秒。

UDP 控制包固定为 66 字节，含 42 字节头、8 字节候选对编号和 16 字节挑战或确认值。会话令牌用于关联事务。信令可使用内置编解码或应用自定义序列化，身份认证和业务加密由应用负责。

## 验证范围

上面的筛选命令运行三项相关测试。测试名称见 [tests/CMakeLists.txt](../tests/CMakeLists.txt)。

[M3 集成测试](../tests/m3.cc) 覆盖共享监听、强制新建、切网、并发分支、 IPv4、IPv6 回环、候选回退、本地 STUN、同时发起、错误 Token、单向可达、确认与应答丢失、早到包、授权拒绝、超时、取消及并发排空。

`PredictedPaths` 还覆盖对称方法、多轮与端口映射配置。回环和受控故障测试不能推断公网成功率，跨主机和真实 NAT 需要单独验证。
