# libp2p 实施方案

**修订日期：2026-12-14**  
**设计依据：[libp2p_design.md](libp2p_design.md)，v3.1 第三方 base / TransportChannel 基线；Socket 配置直接复用 base::SocketOptions。**<br>
**状态：M1 的工程接入、公共类型、random、NetworkMonitor/NetworkContext 及 UDP/DNS 契约代码已落地。NetworkMonitor 同时提供回调与条件编译的协程 API；当前仅在本机 Windows 验证。Linux/macOS 原生运行和真实网络切换尚未验收，P4 及以后尚未实现。详见 [M1 验收记录](m1_implementation.md)。**

实施顺序为：**确认新 API 与模块边界 → 固定并接入第三方 base → 通用扩展和运行时适配 → 原生 IO 与 P2P 数据桥接 → p2p_core Shared IO → STUN/NAT → 普通打洞完整链路 → 对称 NAT → 发布验收**。base 已有平台优化直接复用，先建立关闭 offload 的集成基线，再按实测启用和验证。

## 1. 实施范围与当前起点

工程根目录为 `E:\OSCode\libp2p`。libp2p 优先复用父工程的 base 目标，缺失时通过 [base.cmake](../cmake/base.cmake) 获取固定版本。M1 的本地扩展见 [base 扩展清单](m1_extensions.md)。

当前事实与待办须区分：

| 项目 | 当前状态 | 本轮计划 |
|---|---|---|
| 基础库 | 第三方 base 已具备 EventLoop、Executor、corral、Timer、UDP/TCP、DNS、地址/状态/日志等 | 直接复用，固定版本，不重写旧 Asio 运行时 |
| CMake target | 根工程已链接 `base::base`；p2p_core 为静态库 | 随实际交付增加 target |
| 公共头文件 | p2p.h 已改为当前 IDs/error/NetworkContext 入口 | 独立头文件编译检查已接入 |
| network_monitor / random | 上游没有；本地已新增实现与测试 | 补齐尚未执行的平台验收 |
| Shared IO / P2P 模块 | 公共 ID、NetworkContext 已实现；TransportChannel/SharedUdpSocket 尚未实现 | P4 起实现通道及共享 IO |
| 源码接入 | 通过 `add_subdirectory(libp2p)` 接入 | P9 扩展发布验收 |
| 旧 M1、Timer 报告与 base_tmp | 旧 Asio 实现的记录或备份 | 仅作迁移参考，不能沿用为新基线通过状态 |

### 1.1 目录与依赖归属

```text
libp2p/
├── base/                         # 第三方基础库；namespace base
│   ├── coroutine/               # base::coro 与固定版本 corral
│   ├── network/                 # UDP/TCP/DNS/地址及通用网络监控扩展
│   ├── random.h / random.cc     # 本地已新增通用安全随机字节
│   └── tests/ / examples/ / cmake/
├── p2p/
│   ├── core/                    # IDs、通道、Shared IO、路由分发与必要暂存
│   ├── stun/ / nat/
│   ├── socket_pool/ / punch/
│   └── agent/                   # Agent、Config、Callbacks、TraversalResult
├── CMakeLists.txt / p2p.h / cmake/
├── tests/ / examples/
└── docs/
```

所有 P2P 模块可直接依赖 base::base。p2p_core 仅依赖 base；stun、nat、socket_pool、punch 使用 core 的公共能力；p2p_agent 位于顶部依赖 punch/core。完整接入 target 为 P2P::agent，P2P::core 表示公共数据面。不能让 core 一边提供 Shared IO 给算法模块，一边反向依赖它们来构造 Agent。

以下约定贯穿全部阶段：

- 通用 Status/StatusOr、地址、时间、日志及 IO 复用 base；PeerId、TransactionId、SocketId、ChannelId、NetworkId 和 P2P 错误原因放到 p2p/core，STUN 事务 ID 保留在 stun。
- TransportChannel、SharedUdpSocket、DatagramClassifier、路由分发和 Pending 暂存放到 p2p/core；Socket 配置直接使用 base::SocketOptions，Pending 限制直接列入 Agent Config 并传值给 core 执行。数据报、批量结果、发送队列、背压、缓冲池及平台优化直接复用 base，不重复定义。
- network_monitor/random 可直接修改 base 实现，但不包含 P2P 类型；NAT 缓存失效、事务 Token 生成与重试决策留在 P2P。
- 协程使用 base::coro（corral）。EventLoop 由 TaskProcessor 统一协调即时队列、一次性延迟任务和可复用 Timer。业务使用公开接口，具体选型见[设计方案第 9.2 节](libp2p_design.md#92-第三方-base-基线)。
- 单个 P2P IO 服务采用一个 Executor 执行线程；Start() 为工作线程，Run(callback) 为当前线程。启动成功后才可提交，停止生产者后才关闭接纳。
- base 接收视图默认在同一回调内同步分发，不复制 payload；Pending、跨线程或异步留存时由实际保留方安排副本，避免重复复制。发送 payload 由实际发送方保持有效到 base 最终完成。
- Agent 成功时通过 TraversalResult::channel 移交 unique_ptr<TransportChannel> 给业务；通道强引用 SharedUdpSocket，后者独占 base::UdpSocket。Agent 停止不关闭已交付通道，最后一个候选/通道引用退出后才关闭底层 Socket。整体框架、关系与所有权见设计第 3.1～3.3 节。

### 1.2 设计入口、模块核心类与配图维护

使用者交付契约见设计第 2 章：成功回调提供非空 `unique_ptr<TransportChannel>`，业务保存通道、注册同步接收回调，后续自行握手和传输。Connect 同步返回事务标识，不返回成功通道；首版通道保持 UDP 数据报语义。

Agent 属于上层穿透编排，TransportChannel 属于 core 数据面。完整名称为 `p2p::TransportChannel`，规划文件为 `p2p/core/transport_channel.h/.cc`。成功后的业务数据直接经过通道、SharedUdpSocket 和 base，不经过 Agent 事务状态机。

| 模块 | 核心类（目标设计） | 主要阶段 |
|---|---|---|
| p2p_core | TransportChannel、SharedUdpSocket、DatagramDispatcher、PendingPackets、NetworkContext | P1/P3/P4 |
| p2p_stun | StunClient、StunServer、StunCodec、StunTransaction | P5 |
| p2p_nat | NatDetector、NatCache、PortAllocationDetector | P5 |
| p2p_socket_pool | SocketPool、UdpSocketPool | P6/P7 |
| p2p_punch | PunchCoordinator、PunchPolicy、PunchStrategy、PathValidator、PunchListener、PortPredictor、ProbeBudget | P6～P8 |
| p2p_agent | Agent、TraversalTaskManager；Config/Callbacks/TraversalResult | P6 |
| p2p_portmap | PortMapper（后续规划） | 单独排期 |
| base | 上游运行时与 IO；本地已补充 NetworkMonitor 和安全随机源 | P1～P3 |

本版图片位于 `docs/figures/v3/`，由 `docs/render_design_v3_figures.ps1` 生成。架构、模块、依赖、交付与生命周期改动必须同时更新设计正文、图源和 PNG，不引用旧图片中的历史通道名或 Asio 架构。图中包含 P4 及以后的目标模块，实际实现范围以 M1 记录为准。

实施时使用当前图片核对：[整体框架](figures/v3/01-overview-transport-channel.png)、[模块与核心类](figures/v3/02-modules-transport-channel.png)、[成功交付时序](figures/v3/04-success-sequence-transport-channel.png)、[对象持有关系](figures/v3/05-ownership-transport-channel.png)。以上为改名后的图片路径，与设计正文保持一致。

## 2. 阶段顺序与里程碑

P0～P10 编号保留便于跟踪，但 P1～P3 的内容与完成状态按新基线重新定义。

| 阶段 | 任务 | 前置条件 | 交付 |
|---|---|---|---|
| P0 | 固定模块归属、API 映射、缓冲与逐包发送契约 | v3.1 设计及本地 base 头文件 | 类型/接口/错误映射、验收清单 |
| P1 | 接入第三方 base、修正根工程、实现公共类型 | P0 | 独立构建与父工程接入通过 |
| P2 | base::coro/Executor/Timer 适配与 random 扩展 | P1 | 生命周期、取消、随机源失败测试 |
| P3 | UDP/DNS 接入、network_monitor 扩展与跨平台基线 | P2、P0 IO 契约 | 借用分发、按需留存和原生结果透传可验证 |
| P4 | p2p_core Shared IO、通道、预算和关闭 | P3 | 可共享 Socket 的数据报通道 |
| P5 | STUN Client/Server、NAT 检测 | P4 | NAT 工具与可控测试网络 |
| P6 | 最小 Pool、路径确认、Agent 与普通打洞 | P5 | 直连/Cone 到通道交付闭环 |
| P7 | Pool 扩展与单对称打洞 | P6 | Easy/Hard Symmetric ↔ Cone |
| P8 | 双可预测对称 NAT 与策略收敛 | P7 | 双 Easy Symmetric 与有界失败 |
| P9 | 源码接入、跨平台与真实网络发布验收 | P8 | 可交付版本与覆盖报告 |
| P10 | 已有平台批量/offload 的集成调优及必要补缺 | P9 行为基线与实测 | 可选优化及对照报告 |

- **M1（P1～P3）：新基础库接入可用。** 根工程、通用扩展、协程清理和真实 UDP/DNS 通过当前基线验收；与旧 M1 区分记录。
- M1 的具体迁移任务、验证入口和未完成状态见 [M1 实现与验收](m1_implementation.md)；旧实现与测试保留在[历史档案](m1_implementation_legacy_asio.md)，不能继承为新基线通过状态。
- **M2（P4～P5）：共享 IO 与网络检测可用。**
- **M3（P6）：首个完整 P2P 版本。** 取得已验证通道、收发业务数据并正确退出。
- **M4（P7～P8）：首版策略范围完成。**
- **M5（P9）：发布验收完成。**

路径确认、消息去重与通道发布必须在 P6 普通打洞闭环中完成，不能推迟到对称 NAT 之后。每阶段随实现交付测试，P9 汇总并扩展覆盖。

## 3. P0：接口映射与实施输入

| 事项 | 决策与产物 | 最迟完成 |
|---|---|---|
| 版本与扩展 | 固定 base/corral 提交；记录 base 本地补丁与支持平台 | P1 配置前 |
| 类型归属 | base::Status/StatusOr 与 P2P 原因码分开；公共 ID 在 core；Agent 类型在 agent | P1 头文件编译前 |
| 公开通道交付 | TransportChannel 命名与头文件、非空成功结果、同步接收/借用契约及业务持有示例 | P0/P4/P6 |
| 配置归属 | Config::socket_options 直接使用 base::SocketOptions；四个 Pending 限制字段直接放入 Agent Config，组装层传值给 core，不新增 IO 配置包装 | P0/P4/P6 |
| 运行时 | 旧 Start(bool)/Spawn(promise)/Timer Close 迁移到当前 API；确定各 nursery 所有者与清理流程 | P2 |
| 接收存储 | 同步分发直接借用；仅 Pending/跨线程/异步留存按需复制，明确保留方与预算，禁止视图逃逸 | P3～P4 |
| 发送结果与背压 | 复用 base 逐包结果、SocketOptions 和有界队列；不另做结果类型/映射或通用重试 | P3 |
| 地址与元数据 | 不支持实际目的地址时 core 禁止通配路径；明确截断、TOS、scope 和缺失字段处理 | P3 |
| 背压与退出 | 受理拒绝无回调；队列满如何恢复；最后引用关闭与 Executor 停止顺序 | P4 |
| 协议生命周期 | 固定 Probe/ACK/Confirm/ConfirmAck 编码及五类消息请求/响应、去重、期限 | P6 |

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

1. 保留当前 base checkout，记录上游 URL/提交及后续本地补丁；核对 corral 固定提交与离线源。禁止自动覆盖 base 或把 base_tmp 作为新默认源。
2. 根 CMake 使用 add_subdirectory(base)，将 Base::base 改为实际 base::base。明确 P2P 要求 BASE_ENABLE_COROUTINES=ON，纠正 BASE_BUILD_TESTS/EXAMPLES 等选项，不再使用 BASE_ASIO_ROOT/BASE_FETCH_ASIO。
3. 按依赖图建立实际已实现的 targets；p2p_core 不依赖上层算法，p2p_agent 负责顶层组装。不用空 target 宣称未交付能力已完成。
4. 在 p2p/core/ids.h、error.h 建立 P2P 公共类型与原因码，直接使用 base 的状态、时间、地址、日志；在 p2p.h 移除旧不存在的头文件引用。
5. 父工程通过源码引入 libp2p，验证 base 目标、协程公共头文件和 corral/fmt/Threads 的传递依赖。
6. 独立头文件编译检查、双语 README 与最小使用示例随代码迁移更新；当前已同步代码和文档。

**验收条件：**

- 第三方 base 可独立构建，不引用 P2P；协程关闭配置仍可测试回调能力，P2P 对关闭协程给出明确配置错误。
- 根工程链接实际 target；公开 include 与 namespace 正确，旧 Asio 文件不进入构建。
- 每个 P2P 公开头文件可独立包含，父工程能访问所需的 base/corral 头文件。
- 独立 base 包不导入 P2P；P2P::core 和 P2P::agent 的依赖方向无环。

## 5. P2：运行时适配与 random 通用扩展

**实施顺序：**

1. 按[设计文档第 9.2.1 节](libp2p_design.md#921-协程依赖与命名空间约定)统一协程接口。通过 `base/coroutine/coroutine.h` 引入协程能力，头文件写完整的 `base::coro::`，使用协程的 `.cc` 文件声明 `namespace coro = base::coro;` 后使用 `coro::`。复用 `Executor::Spawn(function,args...)`、nursery 及组合操作。有结果的 Task 在根任务内等待，不提供 use_promise 或旧 JoinHandle 兼容层。
2. 将工作线程接入改为 Start()，当前线程改为 Run(callback)；启动后提交，停止生产者并等提交返回后再 Stop/Shutdown。
3. 明确 Agent、事务、Shared IO、业务适配器各自任务作用域。局部取消不能关闭整个 Executor 或取消其他 Agent/已交付通道。
4. 即时任务使用 `ScopedTask`，一次性延迟任务使用 `ScopedDelayedTask`。协程让出执行权使用 `Yield()`。`WaitFor` 非正时长和 `WaitUntil` 已到期的有效截止时间按 500 微秒延迟调度。周期采样复用 `Timer::SetDeadline`。
5. 通过 `base::FillSecureRandom(std::span<std::byte>)` 获取随机字节，系统依赖由 base 声明。随机源失败向上传播，丢弃部分输出。
6. 建立取消与异步 finally 清理示例，更新 P2P 运行时测试；不修改 corral 上游实现或引入第二套调度器。

**验收条件：**

- 检查 `p2p.h`、`p2p/`、`examples/` 和 `tests/`，确认没有直接包含 corral 头文件或使用 `corral::`，头文件不声明 `coro` 别名。新增模块沿用此约定。
- 独立编译公开头文件，构建示例并运行 CTest，验证协程接口和调用方保持一致。
- Spawn 不内联启动，生产者生命周期与关闭顺序符合当前 base 契约；无启动前排队假设。
- nursery 取消、正常完成、异常退出均正确清理；异步资源通过 coro::try_(...).finally(...) 等待关闭，原生操作仍在访问存储时不能析构。
- Shared IO 可以独立于 Agent 存活，业务任务归属不会因 StopAsync 被误取消。
- Timer 的重设、取消、单等待和两种模式按当前 base 头文件验证；不复用旧 Timer 报告作为通过证据。
- random 覆盖空/大缓冲、系统调用失败及平台实现；失败时调用者不使用部分结果。P2P 各类 ID/Token 的长度与用途在对应模块验证。
- base 不依赖 P2P 类型，BASE_ENABLE_COROUTINES=OFF 仍可使用 random。

## 6. P3：UDP/DNS 接入与 network_monitor 扩展

**实施顺序：**

1. 直接引用 base 数据报、接收视图、逐包发送结果和配置类型；不实现 core 专用 Datagram/SendResult/批次限制或存储框架。
2. 复用 UdpSocket::Open + Bind、StartReceive/async_receive_batch、SendBatch/async_send_batch、Close+WaitClosed/async_close。关闭排空和析构均在所属线程。
3. 验证同步解析/分发无需复制 payload，按通道分组仅整理必要描述符；覆盖零长度、截断、目的地址、IPv6 scope 和 TOS。
4. 对 Pending 和业务异步路径分别验证按需保存及生命周期；使用现有 base 存储工具时遵循所属线程规则，不建立默认业务复制队列。
5. 验证发送受理/完成状态原样返回、发送方 payload 保活，以及 base 发送队列的 ResourceExhausted；不创建第二层等待队列或自动重试器。
6. 接入 DnsResolver::Open/async_resolve/async_close；事务超时与解析器真正退出分开，不能假设系统 getaddrinfo 可立即取消。
7. `GetNetworkSnapshot()` 用于独立查询。NetworkContext 使用监控器产生的非零代次快照。`NetworkMonitor` 复用 Timer 定时采样，`BASE_ENABLE_COROUTINES=ON` 时另提供 `async_wait_change()` / `async_close()`。两种模式互斥，单等待者，等待之间仅保留最新结果，取消可重等，关闭排空后析构。
8. 在 p2p/core/network_context 中将快照映射为 NetworkId/generation；nat 使缓存失效，agent/punch 决定活动事务处理。
9. 测试接缝注入拒绝、错误、取消与迟到通知，并保留真实 base 回环验证。

**验收条件：**

- 同一 Socket 无竞争接收者；同步消费者收到原 payload 视图，不强制复制；借用数据不越过有效期。
- Pending 只复制实际需要暂存的包，业务自行保存的内容不被 core 重复复制；有效副本可跨下一次接收/关闭使用。
- base 受理失败不等待不存在的回调；逐包结果和背压状态正确透传，不能重发整批成功数据。
- 发送方保活 payload 到完成，包括取消；Bind 失败的已 Open Socket 也完成关闭后才析构。
- NetworkMonitor 覆盖快照/订阅一致性、事件合并、线程投递、启动失败后重试、回调内销毁、停止接纳任务后的关闭排空以及关闭后迟到通知。
- NetworkMonitor 协程覆盖首次快照、变化/错误恢复、并发等待拒绝、取消后重等、排队交付取消、finally 清理、ON/OFF 公共 API 与源码接入。当前验证只在本机执行，不向嵌入式设备部署测试。
- Windows、Linux/Android、macOS 分别记录能力和真实验证；未运行的平台不标为通过。

## 7. P4：p2p_core 通道、路由与共享生命周期

**实施顺序：**

1. 实现 SharedUdpSocket，独占 base::UdpSocket 并保持一个接收订阅。复用 base 的发送调度、合批和 offload。验证接收回调内提交的发送在同一轮 Pump 完成时，存储与路由仍有效，回调不会嵌套执行。
2. 实现同步消费者注册、优先级匹配、路由组与注销；STUN/Probe 解析器由上层注册，core 不依赖算法模块。
3. 实现 TransportChannel、ChannelOptions、DatagramClassifier；StartReceive 登记通道回调，StopReceive 仅注销本通道，不能停止其他消费者的底层接收。
4. SendBatch/async_send_batch 做路径检查后复用 base 接口、结果与队列；记录本通道在途操作以等待关闭，但不重新结算跨通道合批结果。
5. 创建 Socket 时直接传入 base::SocketOptions；core 暂存管理接收调用方提供的 Pending 单通道/服务总量限制值，不直接读取 Agent Config。只对发布前及首次安装业务回调前的必要早到包暂存；正常接收直接借用分发。
6. 实现候选/通道对 SharedUdpSocket 的保活及最终关闭屏障，路由/回调避免引用环；内部操作的短期保活必须在完成后释放。
7. 明确发布时 unique_ptr 从事务经 TraversalResult 移交给业务，提供业务保存句柄、安装回调、显式关闭的示例，并与设计第 3.1～3.3 节的框架/所有权图核对。

**主要文件：** p2p/core 下的 transport_channel.h/.cc、shared_udp_socket.h/.cc、datagram_dispatcher.h/.cc、pending_packets.h/.cc、channel_options.h；Socket 配置直接使用 base::SocketOptions，不新增 IO 选项包装、重复的 datagram.h、buffer_storage、buffer_pool 或 send_scheduler 实现。

**验收条件：**

- 一个底层接收入口、一个包至多分发一次；同步路径无 payload 复制，分类器/回调的借用不逃逸。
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
- 使用 [NatDetectionModels](../tests/m2.cc#L153) 验证重复目标去重、超时记录保留以及有效目标和回复来源分别计数。复核失败的 `StunProbeResult` 应标记 `unstable_binding`，并排除在汇总之外。
- 验证 `ApplyExtra` 将补测信息独立保存，允许修正端口趋势，保持主映射、`probe_results`、`valid_target_count` 和 `distinct_source_count` 不变。
- 多目标 Mapping/Filtering 测试绑定同一实际 Socket；缓存中的其他 Socket 映射不能冒充当前候选地址。
- 可控环境覆盖 EIM/ADM/APDM、EIF/ADF/APDF、端口递增/递减/随机、映射超时、丢包和乱序。
- 独立 NAT 工具只链接 nat、stun、p2p_core 和 base 等传递依赖，不链接 p2p_agent；使用同一套 base IO。

测试模拟器执行生产核心代码，通过 core 内部测试接缝与受控网络环境控制条件；不能只模拟最终 NatType 后绕过真实检测逻辑。真实 RFC 5780 测试环境需要可控的多 IP/端口配置，不能依赖任意公网 STUN 服务都具备该能力。

## 9. P6：先完成普通打洞到通道交付的完整链路

本阶段是第一个可供业务试接入的版本。需同时完成穿透算法、协议确认和最小 Agent 集成，不能只以收到 Probe 或收到 RPC 成功响应作为完成标志。

**实施顺序：**

1. 实现 SocketPool 最小能力：创建候选、登记事务、等待命中、按 SocketId 提交探测、取消和停止；成功 Socket 保留在 Shared IO 内。
2. 定义完整 TraversalMessage 负载和错误响应。先实现 SelectPunchListener、SendPunchPacketCone 的执行流程；其他操作明确返回不支持，不能返回空成功。
3. 实现 `PathValidator` 与 Probe/ACK/Confirm/ConfirmAck 编解码，绑定实际 Socket/地址、事务、Token、path_id 和挑战值。
4. 实现 `PunchStrategy`、Direct/Cone 策略及最小 PunchCoordinator；注册观察者后才能发送或响应候选。
5. 在 p2p/agent 实现 Agent、Callbacks、Config、TraversalResult、Statistics 和事务状态机；按第 3.2 节将 Socket 配置和 Pending 限制传给对应创建入口。完成入站授权、消息去重、超时、取消与一次终态回调。
6. 用两个 Agent 完成端到端连接，由业务保存成功回调移交的 unique_ptr<TransportChannel>，注册同步接收回调并复用 base 数据类型发送；验证 Agent 停止后通道继续工作。
7. 验证公网/LAN/IPv4 直连和 Cone 组合；IPv6 地址处理在前期就绪后，本阶段验证 IPv6 直连及失败回退，不扩展为 IPv6 对称 NAT 打洞承诺。

**关键协议用例：**

- 单边 Connect 与同时 Connect 都能推进；确定性 Peer ID 规则仅处理双发起冲突。
- 首包早到、观测源地址与 STUN 地址不同、仅单向可达、错误 Token、重复/迟到响应。
- Confirm/ConfirmAck 丢失后幂等重传；发出 Confirm 后同事务不切换候选。
- 发布与取消竞争只产生一次终态；Pending 业务包在发布前不交给业务。
- Agent StopAsync 返回后无 Agent 回调；已发布通道仍能收发，短期确认记录不保活 Agent。
- 一端发布、另一端最终超时的情况由外部业务超时关闭，不宣称两端原子发布。

**阶段交付：** `examples/p2p_punch/` 下的消息交互与 Shared IO 示例、独立公开头文件、可使用 `<p2p.h>` 的接入程序，以及普通打洞集成测试。

示例消息通道只验证回调边界，不建设信令服务器，也不引入核心序列化依赖。真实环境由应用提供已认证的对端身份和消息传输；缺失远端 NAT 信息时按 Unknown 处理。

## 10. P7：单对称 NAT 打洞

**实施顺序：**

1. 扩展 UdpSocketPool 容量管理、补充、事务关联 SocketId 遍历及多 Socket 探测；验证池耗尽和补充失败。
2. 在 P5 样本分析基础上实现 PortPredictor，处理递增、递减、步长、端口边界、多公网 IP 及过期样本。
3. 实现 SendPunchPacketEasySym、SendPunchPacketHardSym 的请求处理和响应结算。
4. 实现 SymToCone 策略与有界探测预算；命中后使用 P6 同一套路径验证与通道发布流程。
5. 引入同预测域客户端/服务端共用的异步流程锁，覆盖完整采样与探测过程；评估业务流量干扰时降低置信度或回退。

**验收条件：**

- 在可控 NAT 环境中覆盖 Easy Inc/Dec、随机端口及双方角色互换；不能通过预设“成功端口”替代策略探测。
- Hard Symmetric ↔ Cone 的探测有包数、速率、Socket 数和期限上限，不扩大为无界扫描。
- 每个 Socket 独立记录逐包发送结果；关闭一个事务不影响已发布通道或其他事务。
- 成功通道保持实际验证的 Socket；失败、取消和池补充失败均能回收资源。

## 11. P8：双可预测对称 NAT 与策略收敛

**实施顺序：**

1. 实现 SendPunchPacketBothEasySym 的 busy 响应、基础映射和候选池协同。
2. 完成双方角色选择、请求期限与远端等待时间的配合，避免远端仍准备中而本地请求已无条件超时。
3. 实现 EasySymToEasySym 策略，复用预测锁、预算、PathValidator 和发布逻辑。
4. 完善 PunchPolicy 的整个 NAT 组合表、Unknown/低置信度处理及策略失败回退。
5. 验证全部五类穿透操作的请求、响应、重复消息、错误、超时和取消语义。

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

当前可执行的 base 独立验证入口：

```powershell
cmake -S base -B build/base-v3 -DBASE_ENABLE_COROUTINES=ON -DBASE_BUILD_TESTS=ON -DBASE_BUILD_EXAMPLES=ON -DFETCHCONTENT_SOURCE_DIR_BASE_CORRAL=E:/path/to/corral
cmake --build build/base-v3 --config Debug
ctest --test-dir build/base-v3 -C Debug --output-on-failure
```

E:/path/to/corral 为预先准备的固定提交路径。源码接入在 P1 修复对应 CMake 后写入验证记录；本轮不把旧 BASE_ASIO_ROOT 命令当作可执行的新入口。使用全新构建目录，避免混入 build 中旧缓存。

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

base 依据为当前本地固定提交及 [README](../base/README.zh-CN.md)、[UDP 头文件](../base/network/udp_socket.h)、[协程契约](../base/coroutine/README.md) 和 [CMake](../base/CMakeLists.txt)。corral 当前固定提交为 `e9ece78359266efa79fb83a4947cf648f4779fb8`。升级时核对头文件、取消/存储/关闭语义和依赖配置，重跑对应集成测试。

EasyTier 本地参考位置为 `E:\OSCode\EasyTier`，此前记录提交为 `0d9c52b169dc2112687ddefcf571cd01d383193c`；rquic 位于 `E:\OSCode\rquic`。实现前核对实际版本与许可证，不把参考机制等同于可直接复制的协议。

| 阶段 | 参考范围 |
|---|---|
| P4 | EasyTier socket/udp/layer.rs、session.rs 的单入口与保活；不复制业务协议 |
| P5 | connectivity/stun 的 Binding、行为探测与缓存 |
| P6 | hole_punch/udp 的 runtime/client/server；本项目路径确认协议独立验证 |
| P7～P8 | socket_array、common、connector 的候选池、策略与预测流程互斥 |

每个实现提交同时包含必要测试与接口文档。对 base 的扩展记录上游基线、修改文件、原因和验证结果，保持独立构建并便于后续合并上游；不要求用户先批准常规通用补缺，也不隐式推送上游。

此前 45～77 人日只保留为历史粗估，待 P1/P3 接入原型后重新估算剩余工作，P6 再校准；不额外叠加重复测试工期，也不把已有 base 能力按从零实现计算。

## 15. 新基线实施进度

以下完成状态只适用于 v3.1；旧 M1 的勾选与报告不能自动迁移。

- [x] 设计按使用者交付、架构、模块、流程与 IO/协议重排；统一 TransportChannel 命名，并补充模块核心类。
- [x] 生成并检查整体框架、模块、依赖、成功交付、所有权、数据路径、状态和退出 PNG，保留可重生成脚本。
- [x] 计划同步通道文件名、当前 PNG 路径、直接复用 base::SocketOptions 的配置归属及 Pending 限制的阶段任务与验收条件。
- [ ] P0：完成接口/错误码/协议常量清单、桥接原型与完整关闭决策。
- [x] P1：根 CMake/p2p.h 接入、P2P 类型及 base 源码接入在本机验证通过。
- [x] P2：base::coro 生命周期适配与 random 通用扩展在本机验证通过；后续 Agent/Shared IO 任务归属随对应模块验收。
- [x] P3 代码：UDP/DNS 契约、NetworkSnapshot、NetworkMonitor 回调/协程 API 和 NetworkContext 已实现，本机验证通过。
- [ ] P3 完整验收：Linux/macOS 原生运行及真实网络切换尚未验证；不将此前 Android 记录用于新增协程 API。
- [ ] P4：p2p_core Shared IO、分发、预算与关闭通过。
- [ ] P5：STUN、NAT 工具与可控网络可用。
- [ ] P6：普通打洞、路径确认、Agent 和业务通道闭环通过。
- [ ] P7：单对称 NAT 策略与预算通过。
- [ ] P8：双可预测对称 NAT 和有界失败通过。
- [ ] P9：源码接入、跨平台、稳定性和真实网络发布验收完成。
- [ ] P10：按实测进行平台优化集成，单独验收。
