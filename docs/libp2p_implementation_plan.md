# libp2p 实施方案

## PeerConn 应用层实施与验收

本轮在现有 Agent 里程碑上增量实施。后文中应用自行保存 TransportChannel 的步骤继续用于底层 API 测试。

| 顺序 | 工作 | 验收条件 |
| --- | --- | --- |
| 1 | Agent 在任务登记后提供可选的本地事务通知 | 覆盖主动、被动建连，角色切换只登记一次，旧调用者仍可编译 |
| 2 | 增加 p2p/peer_conn.h、.cc 和 P2P::p2p，绑定单个远端并持有 Agent | 一个实例只接受绑定的 PeerId，应用管理多个实例，授权、信令、NAT 与统计复用已有模块 |
| 3 | 接管成功通道，封装单包、批量发送和接收 | 先报告连接再交付数据，按对端隔离，拒绝重复连接和无连接发送 |
| 4 | 实现取消、关闭和统一停止 | 主被动任务均可取消，关闭后可重连，关闭单个对端不阻塞其他对端，实例停止后无回调 |
| 5 | 增加示例、独立头文件编译及回归测试，同步中英文 README | 示例仅持有 PeerConn，Debug 构建与 CTest 全量通过 |

多路径管理另见 [ChannelManager 设计提案](channel_manager_design.md)，本阶段不实现。

实施记录见 [应用入口](../p2p/peer_conn.h)、[运行示例](../examples/peer_conn/main.cc) 和 [多对端测试](../tests/peer_conn.cc)。使用 `cmake --build build --config Debug` 和 `ctest --test-dir build -C Debug --output-on-failure` 复验。测试使用本地回环与本地 STUN，公网 NAT 环境另行验证。

本轮保持现有协议和打洞算法。自动重连、保活及远端离线检测留给业务层。

**修订日期** 2026-12-17 · **代码基线** `6929df7` + M3 工作区 · **设计依据** [libp2p 设计方案 v3.3](libp2p_design.md)

**M3（P6）已完成 Windows 本机回环验证。** [接入与验证记录](m3_implementation.md) 列出实际接口、测试和限制。跨主机、真实 NAT 和跨平台验收仍待完成。

[第 7～8 节](#m2-status) 对照 M2 的实现与验收证据，[第 9 节](#m3-plan) 区分 M3 基线和[新增的八步调整](#easytier-alignment)，[第 15 节](#progress) 汇总状态。

## 1. 实施范围与当前起点

从仓库根目录执行构建。工程优先复用父工程的 base 目标，缺失时通过 [base.cmake](../cmake/base.cmake) 获取固定版本。M1 的扩展背景见 [base 扩展清单](m1_extensions.md)。

| 项目 | 当前状态 | 本轮计划 |
|---|---|---|
| 基础库 | 第三方 base 已具备 EventLoop、Executor、corral、Timer、UDP/TCP、DNS、地址/状态/日志等 | 直接复用，固定版本，不重写旧 Asio 运行时 |
| CMake target | `P2P::core`、`P2P::stun`、`P2P::nat`、`P2P::socket_pool`、`P2P::punch`、`P2P::direct`、`P2P::agent` | 保持依赖单向 |
| 公共头文件 | [p2p.h](../p2p.h) 聚合 Agent、核心类型、通道、STUN 和 NAT | 保留独立头文件编译检查 |
| NetworkMonitor / random | 固定版本的 base 已包含实现 | 补齐真实切网和平台覆盖 |
| 共享 IO | 一个接收入口、按优先级和地址对分发、通道级关闭与共享预算 | 验证候选转通道、取消和 Agent 停止后的独立收发 |
| STUN / NAT | 已实现 UDP Binding、换源、错误区分、逐目标检测和路径汇总 | 复用现有接口，测试 Unknown 和过期观测下的候选选择 |
| 源码接入 | 通过 `add_subdirectory(libp2p)` 接入 | P9 扩展发布验收 |
| 旧 M1、Timer 报告与 base_tmp | 旧 Asio 实现的记录或备份 | 仅作迁移参考，不能沿用为新基线通过状态 |

### 1.1 目录与依赖归属

```text
libp2p/
├── cmake/base.cmake             # 父工程没有 base 目标时获取固定提交
├── p2p/
│   ├── core/                    # IDs、错误、共享 UDP、通道与暂存
│   ├── stun/                    # codec、Bind、StunServer
│   ├── nat/                     # 检测、样本分析、缓存和后台 NatCollector
│   ├── socket_pool/             # 本地 Socket 和事务资源
│   ├── punch/                   # 打洞、验证与策略
│   ├── direct/                  # 独立直连 DirectConnector
│   └── agent/                   # 事务与业务入口
├── CMakeLists.txt / p2p.h
├── tests/ / examples/
└── docs/
```

当前依赖为 `agent → punch → nat → stun → core → base`，另有 `agent → direct → punch` 和 `punch → socket_pool → core`。共享的 [PunchContext](../p2p/punch/punch_context.h) 独立定义在 punch 模块。agent 负责构造上下文并绑定任务回调。DirectConnector 和 PunchServer 直接包含上下文头文件，无需包含 PunchClient 或 agent 的头文件。

[ids.h](../p2p/core/ids.h) 定义会话令牌，[address.h](../p2p/core/address.h) 和 [candidate.h](../p2p/core/candidate.h) 定义地址与候选。[nat_types.h](../p2p/nat/nat_types.h) 定义 NAT 类型和检测结果，[punch_types.h](../p2p/punch/punch_types.h) 定义策略输入与决策。[messages.h](../p2p/signalling/messages.h) 引用这些类型并定义信令消息。UDP 控制包及挑战值仍由 PunchValidator 所在头文件定义。

以下约定贯穿全部阶段：

- 通用 Status/StatusOr、地址、时间、日志及 IO 复用 base；PeerId、TransactionId、SocketId、ChannelId、NetworkId 和 P2P 错误原因放到 p2p/core，STUN 事务 ID 保留在 stun。
- TransportChannel、SharedUdpSocket、路由分发和 Pending 暂存放到 p2p/core；Socket 配置直接使用 base::SocketOptions，Pending 限制直接列入 Agent Config 并传值给 core 执行。数据报、批量结果、发送队列、背压、缓冲池及平台优化直接复用 base，不重复定义。
- network_monitor/random 可直接修改 base 实现，但不包含 P2P 类型；NAT 缓存失效、事务 Token 生成与重试决策留在 P2P。
- 协程使用 base::coro（corral）。EventLoop 由 TaskProcessor 统一协调即时队列、一次性延迟任务和可复用 Timer。业务使用公开接口，具体选型见[设计方案第 9.2 节](libp2p_design.md#92-第三方-base-基线)。
- 单个 P2P IO 服务采用一个 Executor 执行线程；Start() 为工作线程，Run(callback) 为当前线程。启动成功后才可提交，停止生产者后才关闭接纳。
- base 接收视图默认在同一回调内同步分发，不复制 payload；Pending、跨线程或异步留存时由实际保留方安排副本，避免重复复制。发送 payload 由实际发送方保持有效到 base 最终完成。
- Agent 成功时通过 TraversalResult::channel 移交 unique_ptr<TransportChannel> 给业务；通道强引用 SharedUdpSocket，后者独占 base::UdpSocket。Agent 停止不关闭已交付通道，最后一个候选/通道引用退出后才关闭底层 Socket。整体框架、关系与所有权见设计第 3.1～3.3 节。

### 1.2 设计入口、模块核心类与配图维护

使用者交付契约见设计第 2 章：成功回调提供非空 `unique_ptr<TransportChannel>`，业务保存通道、注册同步接收回调，后续自行握手和传输。Connect 同步返回事务标识，不返回成功通道；首版通道保持 UDP 数据报语义。

`TransportChannel` 已实现在 [p2p/core](../p2p/core/transport_channel.h)。P6 发布成功后，业务收发直接经过通道、SharedUdpSocket 和 base，Agent 不参与逐包处理。

| 模块 | 实现入口或规划职责 | 主要阶段 |
|---|---|---|
| p2p_core | TransportChannel、SharedUdpSocket、PendingBudget | P1/P3/P4 |
| p2p_stun | Bind、Encode、Decode、StunServer、ChangeRequest | P5 |
| p2p_nat | DetectNatType、ProbeNatBehavior、SummarizeNatPath、Analyze、ApplyExtra、NatCache、NatCollector | P5、M3.7 |
| p2p_socket_pool | SocketPool | P6/P7 |
| p2p_direct | DirectConnector | M3.12 |
| p2p_punch | PunchPolicy、PunchSignaling、PunchServer、PunchListener、PunchConnector、PunchClient、PunchValidator、PortPredictor | P6～P8 |
| p2p_agent | Agent、TraversalTask、TraversalTaskManager、Config、Callbacks、TraversalResult | P6 含 M3.7～M3.14 |
| p2p_portmap | PortMapper（后续规划） | 单独排期 |
| base | Executor、UDP、DNS、NetworkMonitor 和安全随机源 | P1～P3 |

`docs/figures/v3/` 展示目标架构，包括P6 和后续模块。当前 API 和依赖以第 1.1 节、模块头文件及 [根 CMake](../CMakeLists.txt) 为准。目标架构、交付流程或生命周期发生变化时，同步维护图源与 PNG。

实施时使用当前图片核对：[整体框架](figures/v3/01-overview-transport-channel.png)、[模块与核心类](figures/v3/02-modules-transport-channel.png)、[成功交付时序](figures/v3/04-success-sequence-transport-channel.png)、[对象持有关系](figures/v3/05-ownership-transport-channel.png)。以上为改名后的图片路径，与设计正文保持一致。

## 2. 阶段顺序与里程碑

P0～P10 编号保留便于跟踪，但 P1～P3 的内容与完成状态按新基线重新定义。

| 阶段 | 任务 | 前置条件 | 交付 |
|---|---|---|---|
| P0 | 固定模块归属、API 映射、缓冲与逐包发送契约 | v3.3 设计及本地 base 头文件 | 类型/接口/错误映射、验收清单 |
| P1 | 接入第三方 base、修正根工程、实现公共类型 | P0 | 独立构建与父工程接入通过 |
| P2 | base::coro/Executor/Timer 适配与 random 扩展 | P1 | 生命周期、取消、随机源失败测试 |
| P3 | UDP/DNS 接入、network_monitor 扩展与跨平台基线 | P2、P0 IO 契约 | 借用分发、按需留存和原生结果透传可验证 |
| P4 | p2p_core Shared IO、通道、预算和关闭 | P3 | 可共享 Socket 的数据报通道 |
| P5 | STUN Client/Server、NAT 检测 | P4 | NAT 工具与可控测试网络 |
| P6 基线 | 最小 Pool、路径确认、Agent 与普通打洞 | P5 | M3.1～M3.6 本机闭环 |
| P6 后续 | 后台 NAT、双向策略计算、角色协商、分离主动与被动打洞、独立直连和事务收敛 | P6 基线 | M3.7～M3.14 对齐 EasyTier |
| P7 | Pool 扩展与单对称打洞 | M3.14 | Easy/Hard Symmetric ↔ Cone |
| P8 | 双可预测对称 NAT 与策略收敛 | P7 | 双 Easy Symmetric 与有界失败 |
| P9 | 源码接入、跨平台与真实网络发布验收 | P8 | 可交付版本与覆盖报告 |
| P10 | 已有平台批量/offload 的集成调优及必要补缺 | P9 行为基线与实测 | 可选优化及对照报告 |

- **M1（P1～P3）** 基础类型和运行时已接入。历史记录与未验证项见 [M1 实现与验收](m1_implementation.md)。
- **M2（P4～P5）** 共享 IO 与网络检测可用。当前本机结果见第 8 节，历史平台数据见 [M2 验收记录](m2_implementation.md)。
- **M3（P6）** 已在回环环境取得验证通道、双向收发业务数据并排空退出。跨主机验收待补。
- **M3.7～M3.14（P6 后续）** 已拆分调度、主动执行和服务端监听，移除 PunchCoordinator。已验证和待补项见第 9.3 节。
- **M4（P7～P8）** 实现并验证单对称和双可预测对称策略。
- **M5（P9）：发布验收完成。**

路径确认、消息去重与通道发布必须在 P6 普通打洞闭环中完成，不能推迟到对称 NAT 之后。每阶段随实现交付测试，P9 汇总并扩展覆盖。

## 3. P0：接口映射与实施输入

| 事项 | 决策与产物 | 最迟完成 |
|---|---|---|
| 版本与扩展 | 固定 base/corral 提交；记录 base 本地补丁与支持平台 | P1 配置前 |
| 类型归属 | base::Status/StatusOr 与 P2P 原因码分开；公共 ID 在 core；Agent 类型在 agent | P1 头文件编译前 |
| 公开通道交付 | TransportChannel 命名与头文件、非空成功结果、同步接收/借用契约及业务持有示例 | P0/P4/P6 |
| 配置归属 | Config::socket_options 直接使用 base::SocketOptions；四个 Pending 限制字段直接放入 Agent Config，组装层传值给 core，不新增 IO 配置包装 | P0/P4/P6 |
| 运行时 | 旧 Start(bool)/Spawn(promise)/Timer Close 迁移到当前 API；确定各 `base::coro::TaskGroup` 所有者与清理流程 | P2 |
| 接收存储 | 同步分发直接借用；仅 Pending/跨线程/异步留存按需复制，明确保留方与预算，禁止视图逃逸 | P3～P4 |
| 发送结果与背压 | 复用 base 逐包结果、SocketOptions 和有界队列；不另做结果类型/映射或通用重试 | P3 |
| 地址与元数据 | 不支持实际目的地址时 core 禁止通配路径；明确截断、TOS、scope 和缺失字段处理 | P3 |
| 背压与退出 | 受理拒绝无回调；队列满如何恢复；最后引用关闭与 Executor 停止顺序 | P4 |
| 协议生命周期 | 固定 Probe/ACK/Confirm/ConfirmAck 编码、前置协商和五类打洞操作的去重、期限 | P6～P8 |

### 3.1 复用 base 与按需留存

直接使用 base::Datagram、base::ReceiveBatch、base::ReceivedDatagram、base::SendBatchResult、base::SocketOptions 和 base::SocketCapabilities；core 不定义另一套数据报、批次、提交状态或公开缓冲所有权体系。

默认接收路径为 base 回调 → core 同步路由 → 通道业务回调，直接使用借用 payload。仅当数据需要在回调结束后留存时保存副本：Pending 早到包由 core 负责，业务异步队列或跨线程投递由业务负责；若消费者已经保存到业务存储，core 不再复制一次。直接使用 base 协程接收时，在下一次接收被受理或 Close 前完成处理也可以借用。

base::BufferPool 可用于同线程必要暂存，但必须遵守池与分配的寿命和所属线程归还约束，不把它当作共享租约。业务自有缓冲不纳入一套新的 core 全局引用计费；core 只限制自己实际保留的 Pending 等存储。

发送直接调用 base，payload 由实际发送方保持到最终完成。回调式受理拒绝不产生完成回调；受理成功则返回原生逐包结果。成功或不能确认未提交的包不盲目重发；协议重传由协议层管理。如通用能力确有缺口，再在 base 扩展，不在 core 另建调度、flush、合批或结果映射层。

P0 原型验证同步回调链、通道关闭与 base 完成通知、必要暂存的上限，以及错误透传；不重建第二套公开 IO 后端或运行时。

### 3.2 配置字段与执行边界

| Agent Config 字段 | 设计初值 | 实际执行方 |
|---|---|---|
| socket_options | 使用 base::SocketOptions 的默认值或应用指定值 | 创建方直接传给 base::UdpSocket::Open；base 执行队列、批量及 offload 配置 |
| max_pending_channel_bytes | 64 KiB | core 的单通道 Pending 暂存 |
| max_pending_channel_datagrams | 64 | core 的单通道 Pending 暂存 |
| max_pending_bytes_total | 4 MiB | core 在同一 P2P IO 服务内跨 SharedUdpSocket 统一计数 |
| max_pending_datagrams_total | 4096 | core 在同一 P2P IO 服务内跨 SharedUdpSocket 统一计数 |

数值与设计第 6.4 节一致，属于可配置初值，P0 明确零值、非法组合和溢出时的处理。Pending 仅约束 P2P 必要接收暂存，不修改 base 发送队列的语义。Agent 组装层读取 Config 并传入限制值；core 不包含 Agent Config 头文件，也不保存 Agent 或 Config 引用。core 独立测试直接提供限制值，无需构造 Agent。

## 4. P1：固定并接入第三方 base

**实施顺序：**

1. 使用 [cmake/base.cmake](../cmake/base.cmake) 固定的 base 版本，记录可复现的依赖来源。父工程提供目标时另记其版本。
2. 根 CMake 依次复用 `base::base`、`base`，均不存在时由 FetchContent 获取。libp2p 要求协程开启。独立构建 base 时可另行测试关闭协程的模式。
3. 按依赖图建立实际已实现的 targets；p2p_core 不依赖上层算法，p2p_agent 负责顶层组装。不用空 target 宣称未交付能力已完成。
4. 在 p2p/core/ids.h、error.h 建立 P2P 公共类型与原因码，直接使用 base 的状态、时间、地址、日志；在 p2p.h 移除旧不存在的头文件引用。
5. 父工程通过源码引入 libp2p，验证 base 目标、协程公共头文件和 corral/fmt/Threads 的传递依赖。
6. 独立头文件编译检查、双语 README 与最小使用示例随代码迁移更新；当前已同步代码和文档。

**验收条件：**

- 第三方 base 可独立构建，不引用 P2P；协程关闭配置仍可测试回调能力，P2P 对关闭协程给出明确配置错误。
- 根工程链接实际 target；公开 include 与 namespace 正确，旧 Asio 文件不进入构建。
- 每个 P2P 公开头文件可独立包含，父工程能访问所需的 base/corral 头文件。
- 独立 base 不导入 P2P。六个模块的链接依赖见第 1.1 节。

## 5. P2：运行时适配与 random 通用扩展

**实施顺序：**

1. 按[设计文档第 9.2.1 节](libp2p_design.md#921-协程依赖与命名空间约定)统一协程接口。通过 `base/coroutine/coroutine.h` 引入协程能力，头文件写完整的 `base::coro::`，使用协程的 `.cc` 文件声明 `namespace coro = base::coro;` 后使用 `coro::`。复用 `Executor::Spawn(function,args...)`、`base::coro::TaskGroup` 及组合操作。有结果的 Task 在根任务内等待，不提供 use_promise 或旧 JoinHandle 兼容层。
2. 将工作线程接入改为 Start()，当前线程改为 Run(callback)；启动后提交，停止生产者并等提交返回后再 Stop/Shutdown。
3. 明确 Agent、事务、Shared IO、业务适配器各自任务作用域。局部取消不能关闭整个 Executor 或取消其他 Agent/已交付通道。
4. 即时任务使用 `ScopedTask`，一次性延迟任务使用 `ScopedDelayedTask`。协程让出执行权使用 `Yield()`。`WaitFor` 非正时长和 `WaitUntil` 已到期的有效截止时间按 500 微秒延迟调度。周期采样复用 `Timer::SetDeadline`。
5. 通过 `base::FillSecureRandom(std::span<std::byte>)` 获取随机字节，系统依赖由 base 声明。随机源失败向上传播，丢弃部分输出。
6. 建立取消与异步 finally 清理示例，更新 P2P 运行时测试；不修改 corral 上游实现或引入第二套调度器。

**验收条件：**

- 检查 `p2p.h`、`p2p/`、`examples/` 和 `tests/`，确认没有直接包含 corral 头文件或使用 `corral::`，头文件不声明 `coro` 别名。新增模块沿用此约定。
- 独立编译公开头文件，构建示例并运行 CTest，验证协程接口和调用方保持一致。
- Spawn 不内联启动，生产者生命周期与关闭顺序符合当前 base 契约；无启动前排队假设。
- `base::coro::TaskGroup` 取消、正常完成、异常退出均正确清理；异步资源通过 coro::try_(...).finally(...) 等待关闭，原生操作仍在访问存储时不能析构。
- Shared IO 可以独立于 Agent 存活，业务任务归属不会因 async_stop 被误取消。
- Timer 的重设、取消、单等待和两种模式按当前 base 头文件验证；不复用旧 Timer 报告作为通过证据。
- random 覆盖空/大缓冲、系统调用失败及平台实现；失败时调用者不使用部分结果。P2P 各类 ID/Token 的长度与用途在对应模块验证。
- base 不依赖 P2P 类型，BASE_ENABLE_COROUTINES=OFF 仍可使用 random。

## 6. P3：UDP/DNS 接入与 network_monitor 扩展

**实施顺序：**

1. 直接引用 base 数据报、接收视图、逐包发送结果和配置类型；不实现 core 专用 Datagram/SendResult/批次限制或存储框架。
2. 在 base 层验证 UDP 创建、绑定、回调和协程契约。共享层只调用一次 StartReceive，发送复用 SendBatch、async_send 和 async_send_batch。关闭排空和析构均在所属线程。
3. 验证同步解析/分发无需复制 payload，按通道分组仅整理必要描述符；覆盖零长度、截断、目的地址、IPv6 scope 和 TOS。
4. 对 Pending 和业务异步路径分别验证按需保存及生命周期；使用现有 base 存储工具时遵循所属线程规则，不建立默认业务复制队列。
5. 验证发送受理/完成状态原样返回、发送方 payload 保活，以及 base 发送队列的 ResourceExhausted；不创建第二层等待队列或自动重试器。
6. 接入 DnsResolver::Open/async_resolve/async_close；事务超时与解析器真正退出分开，不能假设系统 getaddrinfo 可立即取消。
7. `GetNetworkSnapshot()` 用于独立查询。`NetworkMonitor` 复用 Timer 定时采样，`BASE_ENABLE_COROUTINES=ON` 时另提供 `async_wait_change()` / `async_close()`。两种模式互斥，单等待者，等待之间仅保留最新结果，取消可重等，关闭排空后析构。
8. 调用方用 `NetworkId{snapshot.generation}` 标识监控快照。采样失败时使用零值禁用缓存复用，更换监控器时重置缓存。agent/punch 决定活动事务处理。
9. 测试接缝注入拒绝、错误、取消与迟到通知，并保留真实 base 回环验证。

**验收条件：**

- 同一 Socket 无竞争接收者；同步消费者收到原 payload 视图，不强制复制；借用数据不越过有效期。
- Pending 只复制实际需要暂存的包，业务自行保存的内容不被 core 重复复制；有效副本可跨下一次接收/关闭使用。
- base 受理失败不等待不存在的回调；逐包结果和背压状态正确透传，不能重发整批成功数据。
- 发送方保活 payload 到完成，包括取消；Bind 失败的已 Open Socket 也完成关闭后才析构。
- NetworkMonitor 覆盖快照/订阅一致性、事件合并、线程投递、启动失败后重试、回调内销毁、停止接纳任务后的关闭排空以及关闭后迟到通知。
- NetworkMonitor 协程覆盖首次快照、变化/错误恢复、并发等待拒绝、取消后重等、排队交付取消、finally 清理、ON/OFF 公共 API 与源码接入。当前验证只在本机执行，不向嵌入式设备部署测试。
- Windows、Linux/Android、macOS 分别记录能力和真实验证；未运行的平台不标为通过。

<a id="m2-status"></a>

## 7. P4：p2p_core 通道、路由与共享生命周期

**当前已实现。** [SharedUdpSocket](../p2p/core/shared_udp_socket.h) 提供 `Open`、`RegisterPacketHandler`、`SendBatch`、`async_send`、`async_send_batch` 和 `closed_event`。接收统一使用同步订阅，协程发送要求调用方保持 Socket 和借用缓冲有效。

[TransportChannel](../p2p/core/transport_channel.cc) 在 `Create` 时登记地址对，首次订阅前有界暂存，`async_close` 注销路由并等待在途操作。控制处理器和通道分别由 [分发测试](../tests/socket_dispatch.cc) 与 [Channels](../tests/m2.cc) 等用例覆盖。Agent 交付后继续收发的场景由 `p2p_punch_example` 覆盖。

**实现与集成检查项**

1. 实现 SharedUdpSocket，独占 base::UdpSocket 并保持一个接收订阅。复用 base 的发送调度、合批和 offload。验证接收回调内提交的发送在同一轮 Pump 完成时，存储与路由仍有效，回调不会嵌套执行。
2. 实现同步消费者注册、优先级匹配、路由组与注销；STUN/Probe 解析器由上层注册，core 不依赖算法模块。
3. 实现 TransportChannel，创建时可直接指定 ChannelId。同一 Socket 上每个地址对只注册一条通道。StartReceive 设置通道回调，StopReceive 暂停应用接收并保留路由。
4. SendBatch/async_send_batch 做路径检查后复用 base 接口、结果与队列；记录本通道在途操作以等待关闭，但不重新结算跨通道合批结果。
5. 创建 Socket 时直接传入 base::SocketOptions；core 暂存管理接收调用方提供的 Pending 单通道/服务总量限制值，不直接读取 Agent Config。只对发布前及首次安装业务回调前的必要早到包暂存；正常接收直接借用分发。
6. 实现候选/通道对 SharedUdpSocket 的保活及最终关闭屏障，路由/回调避免引用环；内部操作的短期保活必须在完成后释放。
7. 明确发布时 unique_ptr 从事务经 TraversalResult 移交给业务，提供业务保存句柄、安装回调、显式关闭的示例，并与设计第 3.1～3.3 节的框架/所有权图核对。

**文件归属。** 分发逻辑在 [shared_udp_socket.cc](../p2p/core/shared_udp_socket.cc)，早到包队列在 `TransportChannel::Context`，共享额度在 `PendingBudget`。复用 `base::SocketOptions`、发送队列和数据报类型。

**验收条件：**

- 一个底层接收入口、一个包至多分发一次。验证重复地址对被拒绝、不同对端独立收包。同步路径无 payload 复制，回调的借用不逃逸。
- 业务独占通道句柄，Agent 停止后已交付通道继续收发；未接走结果句柄时触发清理，不能留下永久后台引用。
- 多个通道共享一个 Socket；关闭一个通道不影响其他通道，只有最后一个候选/通道退出才关闭底层 Socket。
- 通道关闭等待已受理发送及活动回调，不通过关闭共享句柄撤销单个通道；发送方缓冲保持到最终完成。
- base 队列满时直接报告，不转入无界 core 队列；Pending 的单通道/总量限制有效。
- 多个 SharedUdpSocket 共用服务总量限制，不能各自获得一份“总量”预算；Agent 停止后，已交付通道的 Pending 限制及计数仍有效，交付或关闭后正确释放计数。
- SocketOptions 直接透传，复用同一 Socket 的通道不能覆盖冲突配置；core 不依赖 Agent Config，也不增加独立 IO 选项包装。
- 不承诺 base FIFO 未提供的控制优先或严格公平性；混合流量实测如需通用调度改进，先在 base 设计实现。
- core 独立通道测试不宣称穿透已成功；完整 Agent 交付在 P6 验收。

## 8. P5：STUN、NAT 检测与模拟网络

NAT 检测的公开接口与结果类型定义在 [nat_detector.h](../p2p/nat/nat_detector.h)，探测、汇总和分类逻辑实现在 [nat_detector.cc](../p2p/nat/nat_detector.cc)。集成方链接 `P2P::nat`，通过 `result.probe_results[i].nat_info` 查看单个主目标的观测。

**当前已实现。** [Bind](../p2p/stun/stun.cc) 和 `Probe` 使用 `ChangeRequest` 枚举。事务通过 `ready.triggered()` 查询完成状态，协议错误独立保存，只有三轮等待耗尽才报告超时。[StunServer](../p2p/stun/stun_server.h) 支持单 Socket 和双 IP、双端口四 Socket 配置，支持通告地址、指纹、限流、报文长度上限和统计。配置方法见 [服务端指南](stun_server_cn.md)。

[检测示例](../examples/nat_detect/main.cc) 默认最多三轮，按 3、2、2 个目标使用五个不同服务。每轮使用独立 Socket，在轮内共享主端口。单笔重传、库的一轮探测和示例的跨轮重试属于三个层次，不能跨轮拼接过滤结果。详见 [STUN 分析](analysis/002-stun_cn.md) 和 [NAT 检测分析](analysis/003-nat_detection_cn.md)。

**实施顺序：**

1. 实现 STUN 编解码、事务 ID、长度与来源校验、XOR-MAPPED-ADDRESS、重传和截止时间。
2. 把 STUN Client/Server 作为 Shared IO 控制消费者接入，复用同一 base Socket 的发送队列，不新增接收循环。
3. 先交付普通 Binding Client/Server，再加入 RFC 5780 所需多地址/端口行为探测能力。
4. 按[设计文档第 7.1 节](libp2p_design.md#71-stun-与-nat-检测)实现两个 `DetectNatType` 重载。单目标返回 `NatInfo`，目标向量返回 `NatDetectionResult`。`ProbeNatBehavior` 为每个去重后的主目标保留一条 `StunProbeResult`，先完成全部过滤测试，再探测映射并汇总到 `result.nat_info`。
5. 实现端口分配样本分析、置信度、NatInfo 缓存及网络变化失效；优先验证纯样本算法，再关联真实 Socket。
6. 完成 `examples/stun_server/` 和 `examples/nat_detect/`；完善可控 NAT 网络模型，为后续策略共用。

**验收条件：**

- STUN 标准报文编解码与错误报文测试通过；Token、Peer 身份与 STUN 事务字段不能混用。
- 普通 STUN 服务缺少行为探测能力时，返回可确定的信息及 Unknown，不伪造完整 NAT 分类。
- 验证单目标调用直接读取 `info.nat_type()`，向量调用通过 `result.nat_info.nat_type()` 读取整轮分类。只有一个元素的向量也应返回含逐目标记录的 `NatDetectionResult`。
- 使用 [NatDetectionModels](../tests/m2.cc#L216) 验证重复目标去重、超时记录保留以及有效目标和回复来源分别计数。复核失败的 `StunProbeResult` 应标记 `unstable_binding`，并排除在汇总之外。
- 验证 `ApplyExtra` 将补测信息独立保存，允许修正端口趋势，保持主映射、`probe_results`、`valid_target_count` 和 `distinct_source_count` 不变。
- 多目标 Mapping/Filtering 测试绑定同一实际 Socket；缓存中的其他 Socket 映射不能冒充当前候选地址。
- 可控环境覆盖 EIM/ADM/APDM、EIF/ADF/APDF、端口递增/递减/随机、映射超时、丢包和乱序。
- 独立 NAT 工具只链接 nat、stun、p2p_core 和 base 等传递依赖，不链接 p2p_agent；使用同一套 base IO。

测试模拟器执行生产核心代码，通过 core 内部测试接缝与受控网络环境控制条件；不能只模拟最终 NatType 后绕过真实检测逻辑。真实 RFC 5780 测试环境需要可控的多 IP/端口配置，不能依赖任意公网 STUN 服务都具备该能力。

### 8.1 M2 当前验收证据

2026-12-17 在 Windows 的现有 `build` 目录验证 `4634010`，配置为 `RelWithDebInfo`。以下命令从仓库根目录运行。

```powershell
cmake -S . -B build -DBASE_ENABLE_COROUTINES=ON -DBUILD_TESTING=ON -DP2P_BUILD_EXAMPLES=ON
cmake --build build --config RelWithDebInfo --parallel 6
ctest --test-dir build -C RelWithDebInfo --output-on-failure
.\build\tests\RelWithDebInfo\p2p_m2.exe 1000000
```

| 验证范围 | 本次结果 | 证据边界 |
|---|---|---|
| CTest | 5/5 通过，含 socket_dispatch、m2、m1_contracts、m1_io、m1_network_example | 当前配置注册的项目测试 |
| 多目标联合探测 | 10,000 轮，每轮 3 个目标，共 10,000 次额外绑定 | 本机 UDP 与受控映射，验证主端口复用及补测 |
| 单目标 Binding | 1,000,000 笔，最终失败 0，重传 1 次，耗时 25.267 秒 | 串行回环事务，耗时不含前面的多目标测试 |
| 换源与错误 | `p2p_m2` 通过四个入口和四种掩码的 16 种组合及错误处理用例 | 本机回环，尚未验证真实双公网 IP 部署 |

`Transactions` 的统计循环在错误 ID 用例之后清零请求计数，不能将统计中的这一次重传直接归因于该用例。历史平台测试有不同构建配置与用例数，本表只记录本次运行。公网打洞成功率、长期稳定性和最新 Linux/macOS 结果仍需独立验证。

<a id="m3-plan"></a>

## 9. P6：先完成普通打洞到通道交付的完整链路

**本机闭环已通过。** `p2p_m3` 覆盖候选协商、挑战、确认重传、取消和排空。`p2p_punch_example` 在释放两个 Agent 后继续双向收发。回环证据不覆盖实际 NAT 行为。

### 9.1 M3.1～M3.6 基线交付和验收

| 步骤 | 计划交付 | 通过条件 |
|---|---|---|
| M3.1 接口和生命周期 | 落实 P0 遗留的 Agent、Config、Callbacks、TraversalResult、TraversalMessage、受理错误和协议字段 | 明确同步拒绝、异步终态、入站授权、超时取消和唯一所有权转移。核对设计第 2、5、8、9 章 |
| M3.2 最小 SocketPool | 候选创建、SocketId 查找、事务登记、命中等待、取消和停止 | 复用 SharedUdpSocket 及服务级预算，释放未命中候选时不影响通道持有的 Socket |
| M3.3 路径确认 | PunchValidator、挑战与四类 UDP 确认报文、Pending 路由 | 单向可达无法发布。重复确认幂等，失败或取消可清理未发布路由和暂存 |
| M3.4 普通策略 | Direct、Cone 和最小 PunchCoordinator | 覆盖 LAN、公网 IPv4、Cone 组合、IPv6 直连与回退，Unknown 时有界结束 |
| M3.5 Agent 集成 | 事务状态机、消息去重、授权、统计和通道交付 | 同时发起或取消竞争只产生一次终态。停止后无 Agent 回调，业务通道仍可收发 |
| M3.6 双端验收 | `examples/p2p_punch/`、聚合头文件和双 Agent 集成测试 | 业务双向收发、早到包、乱序、重传、关闭与资源排空均通过 |

先用进程内消息传递验证两个 Agent 的回调边界，UDP 数据走真实共享 Socket。实际跨主机测试由应用提供已认证的信令传输。单对称和双对称专项策略分别留给 P7、P8。

### 9.2 M3 基线实现约束与协议用例

1. 实现 SocketPool 最小能力：创建候选、登记事务、等待命中、按 SocketId 提交探测、取消和停止；成功 Socket 保留在 Shared IO 内。
2. 定义完整 TraversalMessage 负载和错误响应。先实现 SelectPunchListener、SendPunchPacketCone 的执行流程；其他操作明确返回不支持，不能返回空成功。
3. 实现 `PunchValidator` 与 Probe/ACK/Confirm/ConfirmAck 编解码，绑定实际 Socket/地址、事务、Token、pair_id 和挑战值。
4. Direct/Cone 共用 `PunchCoordinator`，按路径保存独立验证状态。该结构在 M3.7～M3.13 分步替换。
5. 在 p2p/agent 实现 Agent、Callbacks、Config、TraversalResult、Statistics 和事务状态机；按第 3.2 节将 Socket 配置和 Pending 限制传给对应创建入口。完成入站授权、消息去重、超时、取消与一次终态回调。
6. 用两个 Agent 完成端到端连接，由业务保存成功回调移交的 unique_ptr<TransportChannel>，注册同步接收回调并复用 base 数据类型发送；验证 Agent 停止后通道继续工作。
7. 验证公网/LAN/IPv4 直连和 Cone 组合；IPv6 地址处理在前期就绪后，本阶段验证 IPv6 直连及失败回退，不扩展为 IPv6 对称 NAT 打洞承诺。

**关键协议用例：**

- 单边 Connect 与同时 Connect 都能推进；确定性 Peer ID 规则仅处理双发起冲突。
- 首包早到、观测源地址与 STUN 地址不同、仅单向可达、错误 Token、重复/迟到响应。
- Confirm/ConfirmAck 丢失后幂等重传；发出 Confirm 后同事务不切换候选。
- 发布与取消竞争只产生一次终态；Pending 业务包在发布前不交给业务。
- Agent async_stop 返回后无 Agent 回调；已发布通道仍能收发，短期确认记录不保活 Agent。
- 一端发布、另一端最终超时的情况由外部业务超时关闭，不宣称两端原子发布。

**阶段交付：** `examples/p2p_punch/` 下的消息交互与 Shared IO 示例、独立公开头文件、可使用 `<p2p.h>` 的接入程序，以及普通打洞集成测试。

示例消息通道只验证回调边界，不建设信令服务器，也不引入核心序列化依赖。真实环境由应用提供已认证的对端身份和消息传输；缺失远端 NAT 信息时按 Unknown 处理。

<a id="easytier-alignment"></a>

### 9.3 M3.7～M3.14 对齐 EasyTier（本机实现与验收）

本节接续 M3.1～M3.6 的本机闭环。参考 [NAT 策略选择表](libp2p_design.md#easytier-policy) 和 [单边协商时序](libp2p_design.md#traversal-negotiation)。项目尚未发布，公开头文件、消息、示例和测试只维护一套接口。

**2026-12-17 本机记录**　Windows Debug 在已有 build 目录完成构建，7 项 CTest 通过，p2p_m3 另连续通过 5 次。详见 [接入说明](m3_implementation.md) 和 [M3 测试](../tests/m3.cc)。下列条目同时列出目标和验收要求，未勾选表示仍有验证待补。

| 项目 | 已验证 | 待补证据 |
|---|---|---|
| M3.7～M3.8 | 10/600 秒间隔选择、IPv4 本地检测、切网、检测中停止、双向策略矩阵和专项能力过滤 | 完整时钟推进下的周期调度和迟到样本 |
| M3.9～M3.10 | ReverseCone 验证反向请求和协商丢包。SharedListener 验证复用、并发取消、新建、切网与独立关闭。RequestBoundaries 验证迟到应答、身份和 30/40 秒窗口 | 清理定时器长时运行、容量耗尽 |
| M3.11～M3.12 | 普通打洞、忙碌退避中取消、丢失监听回复、直连与打洞分别胜出、双栈及单向失败 | 专项执行替身、同轮同时就绪、真实 LAN 和公网环境 |
| M3.13～M3.14 | 无协调器继承，各头文件独立编译。验证重复停止、确认丢包、发布取消和通道独立收发 | 完整取消点覆盖和跨平台回归 |

**每一步均按[协程约定](libp2p_design.md#coroutine-execution)实施和验收。** 每次提交保持可编译，运行受影响测试。等待型 API 返回 `base::coro::Task<T>`，优先顺序 co_await，异步收尾使用 async_stop / async_close。只在并行分支和独立后台服务使用任务组或根任务。禁止为同步计算和借用报文解析添加无意义的挂起点。

- 每个等待点至少覆盖正常恢复和取消。涉及重试时另测超时、同步完成、迟到结果和重复通知，检查总期限不延长。服务和事务分别持有自己的任务组。
- 使用 base::Clock、Executor、TaskGroup 和 RunTaskGroup，不直接引用 corral。代码注释用英文，类型和成员声明放头文件，保持 public 在前、private 在后。

#### M3.7 后台 NAT 信息

在 `p2p/nat` 引入 NatCollector，复用 DetectNatType 和已有补测。Agent 启动时读取快照，首次读取触发后台任务。DetectNat 请求刷新，GetNatInfo 读取快照。使用 base 的时钟、协程和取消机制。

- 用可控时钟验证首次读取立即返回、重复触发只启动一轮、失败或 Unknown 在 10 秒后重试、完成检测后 600 秒刷新。Symmetric 缺少补测时走 10 秒分支。
- 覆盖无 STUN 配置、网络变化、过期与迟到结果、停机期间回调。换网络后旧样本不覆盖新结果，临时映射不用于新打洞 Socket。已有直连不受后台失败影响。

#### M3.8 纯策略决策

在 `p2p/punch` 实现 PunchPolicy。先按 Rust 计算本端方法，再用同一组输入计算反方向。独立测试方法表、主动方资格和事务内仲裁。公开连接结果用 ConnectionMethod，打洞决策用 PunchMethod，候选来源用 CandidateType。策略决策层不创建 Socket。

- 以固定的预期表覆盖 5 × 5 个有方向的 NAT 组合及对称打洞开关的两个取值。另测 NatType 每个枚举到分类的映射及 EasySym 增减方向。不得以生产选择函数生成测试期望。
- 覆盖 Unknown → Open、Open → Unknown、双方 Unknown、Cone → Sym 及其反向、双 EasySym 的 PeerId 两种顺序。任一方禁用专项方法时验证共同决策。None 只约束 UDP 主动打洞。
- 区分方法可选与执行能力。P7/P8 前用测试替身验证 S/E 方向，实际任务不得宣告或调用尚未实现的能力。不可用时执行设计规定的有界回退。

#### M3.9 PunchSignaling、协商与反向打洞

在 `TraversalMessage` 中加入 NegotiateTraversal，把候选交换与实际监听器申请分开。同步调整 `on_incoming`、`ConnectOptions`、结果结构及示例。管理器独立保存事务发起方和打洞主动方，替换原有单一 leader 判定。直连路径由事务发起方按需分配奇数 pair_id，打洞路径由打洞主动方按需分配偶数 pair_id。事务发起方保留最终 Confirm 权。打洞请求可反向发送。

PunchSignaling 把请求及应答等待封装为协程。先登记再发送，完成、失败、超时、取消都撤销登记。请求号与路径编号独立。协商冻结允许的尝试顺序，同一信令重传保持编号和负载，新尝试分配新编号。

- 仅 A 调用 Connect。用策略替身分别验证 A 主动、B 主动、双方都可主动及双方都不能主动。A 为 Cone、B 为 EasySym 时，开启 S 能力后应由 B 请求 A 的监听器，仍由 A 确认和按本地 ID 取消。
- 测试同时发起、重复授权请求、协商响应丢失、反向监听请求早到、角色或 Token 不符、请求号碰撞、过期提示及取消后迟到。一次授权只建一笔任务，重试不重置期限或预算。
- 消息拒绝和本地能力不足需有明确结果。不能在双方都等待对端时耗尽总时限。禁用或未授权的目标不得收到探测。

#### M3.10 PunchServer 与 PunchListener

- 由 Agent 组装独立的 PunchServer，启动服务并登记请求处理器后才开放主动打洞。服务端不依赖某个本地 Connect。五类操作分别处理，未实现的专项操作立即返回不支持。
- 为监听创建、映射获取、批次发送和退役提供可等待的协程。实现 Pending、Active、Retiring，按网络代次、映射、容量及强制新建标志选择。C 返回监听地址前登记来源观测，区分声明地址与实际地址。
- 验收两个 Peer 共用监听器、重复请求合并、强制新建、无端口映射能力、创建失败、超时回收与切网。推进时钟检查 5 秒清理和 40/30 秒活动及选择窗口。取消一笔事务不干扰另一笔，服务停止不关闭已交付的通道。

#### M3.11 PunchConnector、PunchClient 与普通打洞

- 按 [三种策略时序](libp2p_design.md#punch-sequences) 先落实 C。PunchConnector 管尝试顺序、期限、退避和预算，PunchClient 用成员协程完成一次方法调用。客户端和服务端分别由 Agent 持有，复用信令、时钟和共享 IO。
- C 先选监听器，再获得本地实际映射。首个探测发出后并发等待反向操作与路径验证。测试反向 RPC 慢于 UDP 验证、回复丢失和操作完成但未验证三种情况。不能把操作成功直接上报为通道成功。
- 用受控替身验证 `try_cone_before_sym` 默认开启、显式禁用、C 成功跳过专项、普通尝试失败仍给专项留出预算、Busy 退避期间取消。S/E 真实能力分别留到 P7/P8。

#### M3.12 DirectConnector 独立直连

- `p2p/direct` 只使用授权的有效地址。事务协程通过 RunTaskGroup 并发启动直连与允许的打洞分支，失败分支只结束自身。无 STUN、无 UDP 主动方法时仍能独立验证直连。
- 覆盖 LAN、公网、IPv6、直连先成功、打洞先成功、同轮成功和两者均失败。核对同轮直连优先、首次 Confirm 锁定、唯一交付和结果中的实际 ConnectionMethod。

#### M3.13 精简事务管理并移除 PunchCoordinator

| 原职责 | 迁移目标 |
|---|---|
| 继承得到的事务 ID、角色、期限、错误、取消和 Pending | 独立的 `p2p/agent/traversal_task.h/.cc`，取消继承 |
| Gather、Negotiate、Receive、Select | 管理器保留准入与事务仲裁。地址准备交给各分支，请求关联交给 PunchSignaling，监听操作交给 PunchServer |
| Punch、Probe、Send、HandlePunchPacket | PunchConnector 调度，PunchClient 和 PunchListener 各自注册收包入口，复用编解码和 PunchValidator |
| Prepare、Confirm、InstallReplay、Publish | 事务内统一选路与预留，管理器裁决发布，短期重放只依赖必要的共享 IO 资源 |

- 各步先迁移调用点和对应测试。确认无生产调用依赖后，删除 `punch_coordinator.h/.cc` 及构建引用。确认 direct 与 punch 不依赖 agent 头文件，未引入第二套执行器或策略工厂。
- 取消单一 leader 分支。用同一连接中不同的事务发起方和打洞主动方检查最终选路、取消 ID、原事务 Token 和唯一终态。确认不再通过通用候选列表驱动全部策略。

#### M3.14 集成回归与进入 M4 的条件

在已有 build 目录构建并运行 CTest，扩展 `p2p_m3` 和双端示例，覆盖并发入站和出站、重复停止、订阅先于任务组退出、早到包、ConfirmAck 丢失、取消发布、Agent 释放后通道继续收发。更新接入说明、分析文章及配图，保留中文示例注释。

**进入 P7 的条件**为 M3.7～M3.14 本机用例通过，直连和普通打洞可独立交付，组合时每笔事务仅一次终态。停止后无悬挂的请求、定时器、借用或 Agent 回调。真实 NAT 和跨平台证据另行记录。

## 10. P7（M4.1）：单对称 NAT 打洞

**实施顺序：**

1. 扩展 SocketPool 容量管理、补充、事务关联 SocketId 遍历及多 Socket 探测；验证池耗尽和补充失败。
2. 在 P5 样本分析基础上实现 PortPredictor，处理递增、递减、步长、端口边界、多公网 IP 及过期样本。
3. 实现 SendPunchPacketEasySym、SendPunchPacketHardSym 的请求处理和响应结算。
4. PunchConnector 在允许时先尝试 C。未命中再由 PunchClient 执行 S，准备池、选择监听器、尝试直接连接该地址，再按观测与预算决定后续分支。PunchServer 处理反向操作。验收实际策略上报及反向角色。
5. 客户端和服务端共享 SymPunchLock，覆盖完整采样与探测过程。客户端可取消等待，服务端忙时返回 Busy。取消、错误和超时后锁必须可再次取得，退避时不持锁。

**验收条件：**

- 在可控 NAT 环境中覆盖 Easy Inc/Dec、随机端口及双方角色互换；不能通过预设“成功端口”替代策略探测。
- Hard Symmetric ↔ Cone 的探测有包数、速率、Socket 数和期限上限，不扩大为无界扫描。
- 每个 Socket 独立记录逐包发送结果；关闭一个事务不影响已发布通道或其他事务。
- 成功通道保持实际验证的 Socket；失败、取消和池补充失败均能回收资源。

## 11. P8（M4.2）：双可预测对称 NAT 与策略收敛

**实施顺序：**

1. 可选前置 C 结束后，E 专项直接执行 SendPunchPacketBothEasySym，不发 SelectPunchListener。用信令轨迹分别验证开启和关闭前置 C 时的调用顺序、Busy 响应和基础映射。
2. 完成双方角色选择、请求期限与远端等待时间的配合，避免远端仍准备中而本地请求已无条件超时。
3. 实现 EasySymToEasySym 策略，复用预测锁、预算、PunchValidator 和发布逻辑。
4. 开放 E 能力，复跑 M3.8 的策略表和双 EasySym 角色用例，核对低置信度回退及无适用方法时的行为。
5. 验证前置协商与五类打洞操作的请求、响应、重复消息、错误、超时和取消语义。

**验收条件：**

- 双方递增/递减等可预测模拟条件下能完成协同打洞，并交付实际验证路径。
- busy、并发发起、预测被干扰、探测包乱序等情况不会产生无限重试或重复成功回调。
- 本地 Cancel 不依赖远端立即停止；远端按自身预算结束工作。
- 双 Hard Symmetric、Easy ↔ Hard 等不承诺场景有界失败，交给外部决定备用路径。

## 12. P9：发布验收与源码接入

汇总前序测试，扩展真实家庭/企业/移动/CGNAT/IPv6 网络、重复创建/关闭、混合业务与新打洞、网络切换及长时间运行。性能记录 PPS、吞吐、批次大小、复制次数、CPU、P99 排队延迟、峰值内存及丢包。报告 base/corral 提交、本地扩展、系统/工具链及能力开关；不沿用旧 M1 或上游性能结论。

| 配置 | 必须验证 |
|---|---|
| 独立 base + BASE_ENABLE_COROUTINES=ON | 原有 IO 与新增 network_monitor/random 契约、协程 API |
| libp2p 源码接入 | 分别验证复用父工程已有 base 目标和自动获取 base |
| 独立 base + BASE_ENABLE_COROUTINES=OFF | 回调 API 和通用扩展正常；不获取 corral |
| 全工程 + 协程 ON | core/算法/agent 依赖无环、真实 IO、协议及端到端验证 |
| 全工程 + 协程 OFF | 配置阶段明确拒绝 P2P 协程要求 |
| 离线 corral 固定源 | 无意外下载，使用指定匹配提交；缺少源时明确失败或按显式联网配置处理 |
| std::format / BASE_USE_FMT=ON | 使用实际支持的工具链，传递一致宏及 fmt 依赖 |
| 仅 core 或 NAT 子集 | 不链接 Agent；公开 API 和传递 base 依赖可消费 |
| 完整 P2P::agent | p2p.h 单独包含可用，完整连接/通道/关闭示例通过 |
| Windows / Linux / Android / macOS | 支持平台分别记录真实运行、交叉编译及未覆盖项目 |

P1/P3 先完成独立构建和父工程接入，P9 再验证组件组合、版本和补丁说明。base 当前是静态库，新增共享库支持须单独验证。

独立验证 base 时可使用 libp2p 默认下载的源码。以下示例假定 `build/_deps/base` 已存在，父工程提供目标时改用对应源码目录。单独的构建目录用于隔离 base 测试配置。

```powershell
cmake -S build/_deps/base -B build/base-v3 -DBASE_ENABLE_COROUTINES=ON -DBASE_BUILD_TESTS=ON
cmake --build build/base-v3 --config Debug
ctest --test-dir build/base-v3 -C Debug --output-on-failure
```

**发布门槛：** 设计第 10.2 节场景均有用例或覆盖说明，所有必须场景通过；无已知悬空回调、重复恢复、双接收者、重复发送或无界内存增长。成功率与性能目标在测试前明确，不以单次成功替代验证。

## 13. P10：已有平台批量/offload 集成优化

base 已有 Linux sendmmsg/recvmmsg、GSO/GRO 和可用时的 Windows USO/URO。该阶段验证其在 P2P 实际流量与路由中的收益，不从零重建后端：

1. 对照普通发送/逻辑批量/原生批量，记录固定接收缓冲和单包长度配置对批次的影响。
2. 验证发送分段的地址、接口、TOS、长度与存储分组规则；保持逐包结果可追溯。
3. 验证 base 接收合并拆分、core 借用分发与必要暂存，能力启停不改变路由、数据报边界和关闭语义。
4. 覆盖 Auto/Required/Disabled、运行时回退与错误；只重试确认未提交数据。
5. 通用队列、调度与 IO 缺陷在 base 修复；路由与 Pending 暂存在 core 优化，探测预算由 punch 管理。性能报告区分各模块成本。

TCP 打洞、主动端口映射、复杂业务适配另行排期，不把 base 已有 TCP 能力误认为 P2P TCP 打洞已实现。不链接 rquic、MsQuic 或 QUICHE。

## 14. 版本参考与维护要求

[依赖声明](../cmake/base.cmake) 固定 base 提交 `cc62d53160c9054bf2d10074717e14a2291625e2`，该版本固定 corral 提交 `e9ece78359266efa79fb83a4947cf648f4779fb8`。升级时核对头文件、取消、存储、关闭和依赖配置，重跑对应集成测试。

EasyTier 本地参考位置为 `E:\OSCode\EasyTier`，本次核对提交为 `0d9c52b169dc2112687ddefcf571cd01d383193c`；rquic 位于 `E:\OSCode\rquic`。实现前核对实际版本与许可证，不把参考机制等同于可直接复制的协议。

| 阶段 | 参考范围 |
|---|---|
| P4 | EasyTier socket/udp/layer.rs、session.rs 的单入口与保活；不复制业务协议 |
| P5 | connectivity/stun 的 Binding、行为探测与缓存 |
| P6 | hole_punch/udp 的 runtime/client/server；本项目路径确认协议独立验证 |
| M3.7～M3.14 | connectivity/stun/collector、direct、hole_punch/peer_adapters 和 udp/binding、common、task、connector、client、server、rpc、punch_listener。逐项对应见[设计第 7.3 节](libp2p_design.md#punch-architecture) |
| P7～P8 | socket_array、common、connector 的候选池、策略与预测流程互斥 |

每个实现提交同时包含必要测试与接口文档。对 base 的扩展记录上游基线、修改文件、原因和验证结果，保持独立构建并便于后续合并上游；不要求用户先批准常规通用补缺，也不隐式推送上游。

原 45～77 人日仅作历史粗估。按新增八步和剩余外场验证范围重新估算。

<a id="progress"></a>

## 15. 新基线实施进度

勾选表示对应描述范围已完成。P4、P5 的本机验收和后续集成、平台验证分开记录。

- [x] M3.1 已落实 Agent 受理错误、信令字段、控制报文格式、通道发布与退出契约。
- [x] P1：接入第三方 base、公共 ID、错误类型及独立头文件编译检查。
- [x] P2：base::coro 生命周期适配和安全随机源已接入。
- [x] P3 本机：UDP/DNS 契约、NetworkSnapshot 和 NetworkMonitor 已实现并验证。
- [ ] P3 补验：真实网络切换、最新版本 Linux/macOS 原生回归及移动平台覆盖。
- [x] P4 本机：共享 Socket、分发、通道收发、早到包预算和独立关闭通过当前回归。
- [x] P5 本机：STUN、NAT 检测、受控模型和回环压力验证通过，结果见第 8.1 节。
- [ ] M2 补验：双公网 IP 换源、长时间驻留和跨网络验证，随 M3 集成及发布验收跟踪。
- [x] P6 本机实现已完成，包含 Direct、Cone、路径确认、Agent 与通道交付。
- [ ] P6 外场验收待补，覆盖跨主机 LAN、公网、真实 NAT、双栈及其他平台。
- [ ] M3.7：后台检测、刷新与停机验证。
- [x] M3.8：有方向的策略矩阵、主动方选择和执行能力验证。
- [ ] M3.9：PunchSignaling、单边反向发起与双发起冲突验证。
- [ ] M3.10：PunchServer 与 PunchListener 复用、退役和事务隔离。
- [ ] M3.11：PunchConnector、PunchClient、普通打洞与策略退避。
- [ ] M3.12：独立直连与并发选路。
- [x] M3.13：解除事务继承，移除 PunchCoordinator，检查依赖方向。
- [ ] M3.14：协程取消、排空、唯一交付和整体回归。
- [ ] P7：单对称 NAT 策略与预算通过。
- [ ] P8：双可预测对称 NAT 和有界失败通过。
- [ ] P9：源码接入、跨平台、稳定性和真实网络发布验收完成。
- [ ] P10：按实测进行平台优化集成，单独验收。
