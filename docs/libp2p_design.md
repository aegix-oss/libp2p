# libp2p 设计方案

**版本：v3.1 · 第三方 base / TransportChannel**  
**修订日期：2026-12-14**  
**状态：M1 已接入 base `865d850`，安全随机源和网络监控已在本机 Windows 验证。TransportChannel、Shared IO、算法及 Agent 仍为后续设计。跨平台验收范围见 [M1 实现记录](m1_implementation.md)。**

本文先说明使用者得到什么，再说明架构、模块、流程和底层契约。[实施计划](libp2p_implementation_plan.md)负责阶段任务与进度，[M1 实现与验收](m1_implementation.md)细化 P1～P3；[旧 M1 档案](m1_implementation_legacy_asio.md)、Asio 和 Timer 报告不作为当前基线的验收证据。

| 阅读目标 | 对应章节 |
|---|---|
| 了解库的能力与边界 | 第 1 章 |
| 了解成功后交付什么、如何收发 | 第 2 章 |
| 了解总体框架与三个关键对象 | 第 3 章 |
| 查看模块、核心类、文件与依赖 | 第 4 章 |
| 了解建连、失败、交付和退出流程 | 第 5 章 |
| 了解 base 复用、数据寿命和背压 | 第 6 章 |
| 了解 NAT 检测与策略 | 第 7 章 |
| 了解控制消息与路径验证协议 | 第 8 章 |
| 查看配置、基础库扩展和构建边界 | 第 9 章 |
| 查看验证门槛与待定项 | 第 10 章 |

## 1. 产品定位与首版范围

libp2p 是一个独立的 **NAT 穿透与 UDP 路径建立库**。给定已知 Peer 及外部消息传输能力，库收集网络信息、选择候选、执行有界探测、验证双向可达、确认双方选择的路径，最后交付业务可收发数据的传输通道。

### 1.1 输入、过程与输出

| 阶段 | 使用者提供 | libp2p 提供 |
|---|---|---|
| 初始化 | 本地 Peer ID、STUN 配置、base::Executor、回调 | Agent 与检测/穿透入口 |
| 建立路径 | 对端身份、可用的远端 NAT/候选信息、经过认证的控制消息传输 | 事务 ID、进度、超时/取消和结果回调 |
| 穿透成功 | 接收并保存成功结果 | 非空 TransportChannel + 实际路径信息 |
| 业务传输 | 业务协议、接收回调、发送缓冲 | 已验证路径上的数据报收发、错误反馈和显式关闭 |

远端信息缺失或过期时按 Unknown 处理，不凭无效端口预测启动策略。入站请求先由应用授权，再分配探测资源和发包。

### 1.2 能力边界

| 首版内部负责 | 外部业务负责 | 后续可选 |
|---|---|---|
| STUN Client/Server、NAT Mapping/Filtering 与端口行为检测 | Peer 身份认证、控制消息实际发送/序列化 | TCP 打洞 |
| 公网/LAN IPv4 直连、IPv6 直连 | 业务握手、加密、可靠传输、拥塞控制 | UPnP / NAT-PMP / PCP |
| Cone ↔ Cone、Symmetric ↔ Cone、双可预测 Symmetric | 长期保活、重连、业务协议和备用路径选择 | 特定业务协议适配 |
| 路径确认、通道交付、共享 Socket 生命周期 | Executor 与应用退出流程 | 进一步的平台性能调优 |

双 Hard Symmetric、Easy ↔ Hard 不承诺打通；失败必须有界。base 已有 TCP 能力不等于本库已支持 TCP 打洞。库不承担 VPN、路由、虚拟网卡或信令服务器，也不承诺与 EasyTier 的线协议互通。

## 2. 对使用者的交付契约

### 2.1 穿透成功后得到什么

**成功时，使用者通过 on_traversal_succeeded 收到 TraversalResult，其中包含独占持有的 TransportChannel。** 它是可以立即注册接收回调、提交 UDP 数据报并查询已验证端点的业务入口；不是仅返回一对 IP/端口，也不向使用者移交原生 Socket。

通道统一命名为 `TransportChannel`，完整名称为 `p2p::TransportChannel`，由命名空间表达 P2P 归属。首版依然是**保留 UDP 包边界的数据报通道**：名称中的 Transport 不表示可靠字节流、已认证业务连接或已经完成业务握手。规划头文件为 `p2p/core/transport_channel.h`。

成功必须同时满足：

1. 在实际候选 Socket 上完成双向 Probe/Ack 挑战验证。
2. 对端确认的是同一候选路径，通道路由已成功发布。
3. 本事务进入唯一成功终态，交付非空通道；此后 Cancel 不得撤销该通道。

```cpp
// namespace p2p; target public API
struct TraversalResult {
    TransactionId transaction_id;
    PeerId remote_peer;
    base::SocketAddress local_address;
    base::SocketAddress remote_address;
    NatType local_nat_type;
    NatType remote_nat_type;
    PunchMethod punch_method;
    PathType path_type;
    std::chrono::milliseconds punch_duration;
    std::unique_ptr<TransportChannel> channel;
};
using TraversalSucceededCallback =
    std::function<void(TraversalResult result)>;
```

| 字段 / 行为 | 语义 |
|---|---|
| channel | 非空、只移动；业务移入自己的 Connection/Transport 保存 |
| local_address | 实际选中路径的本地端点，不是 STUN 看到的公网映射 |
| remote_address | 实际验证通过的远端端点，不盲用信令中的候选 |
| remote_peer | 来自经过认证的外部身份关联；UDP 路径验证不替代业务认证 |
| NAT 类型 / 方法 / 耗时 | 诊断和统计信息，不是可永久复用的网络保证 |
| 成功后 | 保持原 Socket 和唯一接收入口；无需关闭、重新绑定或接管原生句柄 |
| 失败或取消 | 通过 on_failed 报告事务和原因，不交付成功通道 |
| 成功后的 IO 错误 | 通过通道的收发结果/接收错误回调报告，不重发该事务的失败终态 |

Connect 的同步返回值仅标识异步事务，**不是连接结果**。已受理事务只触发一次成功或失败终态回调；取消作为失败原因。同步受理拒绝与异步失败的具体返回形式在 P0 锁定，不能混为“同步返回成功通道”。

### 2.2 传输通道接口

以下为目标接口，底层数据与回调类型直接复用 base：

```cpp
class TransportChannel {
public:
    using ReceiveCallback = base::UdpSocket::ReceiveCallback;
    using ReceiveErrorCallback = base::UdpSocket::ReceiveErrorCallback;
    using SendBatchCallback = base::UdpSocket::SendBatchCallback;

    virtual ~TransportChannel() = default;
    virtual ChannelId id() const noexcept = 0;
    virtual base::SocketAddress local_address() const = 0;
    virtual base::SocketAddress remote_address() const = 0;
    virtual base::Status StartReceive(
        ReceiveCallback receive, ReceiveErrorCallback error) = 0;
    virtual void StopReceive() = 0;
    virtual base::Status SendBatch(
        std::span<const base::Datagram> packets,
        SendBatchCallback completion) = 0;
    virtual base::coro::Task<base::SendBatchResult> async_send_batch(
        std::span<const base::Datagram> packets) = 0;
    virtual base::coro::Task<void> async_close() = 0;
};
```

| 能力 | 对业务的明确约定 |
|---|---|
| StartReceive | 为本通道登记一个同步批次回调；重复订阅拒绝，不增加底层接收者 |
| 接收数据 | base::ReceiveBatch 借用视图，同步消费可不复制；需跨回调保存时由保留方安排副本 |
| StopReceive | 仅停止本通道交付；其他通道和控制消费者照常工作 |
| SendBatch | 检查已验证路径后交给 base；返回受理 Status，接受后恰好一次完成回调 |
| async_send_batch | 沿用 base 最终逐包结果；发送方保持 payload 有效到完成/取消排空 |
| 发送目标 | 必须匹配本通道远端、本地源地址和接口，不是任意地址发送接口 |
| async_close | 停止新操作、注销路由、等已受理操作及回调完成；最后引用才关闭 Socket |
| 不提供 | 可靠性、自动加密、业务重传、自动地址迁移、独占原生 Socket 接管 |

这些方法和最终析构在所属 Executor 线程执行。外部线程通过已启动 Executor 的 Post/Invoke 等入口进入；句柄存于业务对象不改变其线程约束。业务需要跨线程处理数据时，先在接收回调内保存所需内容，再投递业务工作。

### 2.3 业务如何使用

```cpp
// Illustrative application code, running on the owning Executor thread.
callbacks.on_traversal_succeeded =
    [&](p2p::TraversalResult result) {
        auto& connection = connections.Create(result.remote_peer);
        connection.channel = std::move(result.channel);

        auto status = connection.channel->StartReceive(
            [&connection](base::ReceiveBatch batch) {
                // Consume synchronously; retain data only if the protocol needs it.
                connection.protocol.OnDatagrams(batch);
            },
            [&connection](base::Status error) {
                connection.OnTransportError(error);
            });
        if (!status.ok()) {
            connection.RequestClose(); // Schedule and await async_close.
            return;
        }
        connection.BeginHandshake(); // Application protocol, not P2P negotiation.
    };
```

connections、protocol、RequestClose 和 BeginHandshake 均为应用自定义示意。应用保证回调引用的 connection 活到通道关闭完成，回调中不阻塞；回调异常在通道分发边界处理，不能传播至 base 后关闭同 Socket 的所有通道。接收后立即异步发送回显也要保持 payload 到发送完成，不能借用即将失效的接收字节。

业务保存的通道可以独立于 Agent 使用。业务握手失败、对端离线或需要换路时，由业务关闭通道并决定是否重新 Connect；不能把“路径建立成功”解释成业务已经连上。

## 3. 总体框架与对象关系

### 3.1 整体运行框架

![整体框架：外部应用、穿透控制面、传输通道与第三方 base](figures/v3/01-overview-transport-channel.png)

图中绿色为检测/穿透控制面，蓝色为通道与共享 Socket 数据面，橙色为基础运行时。Shared IO 是 p2p_core 内部职责集合，**不是第二套 IO 库或独立运行时**。同一个 base Executor 驱动控制面和数据面，数据不逐包经过 Agent 状态机。

### 3.2 Agent、TransportChannel 与 SharedUdpSocket

| 对象 | 核心职责 | 关系与数量 |
|---|---|---|
| Agent | 组装模块、管理事务、处理外部控制消息、交付一次结果 | 一个 Agent 可管理多个事务并交付多个通道 |
| TransportChannel | 面向业务，表示一条已验证路径，校验收发端点 | 业务独占句柄；一个通道关联一个 SharedUdpSocket |
| SharedUdpSocket | 唯一底层接收、消费者路由、共享生命周期，调用 base 收发 | 独占一个 base::UdpSocket，可被多个候选/事务/通道引用 |

三者是协作关系。Agent 建立路径，SharedUdpSocket 保持实际 Socket，TransportChannel 是业务访问该路径的入口。两个不同 Peer 的通道可以共享一个本地 Socket；同一地址元组的复用须按第 6.3 节配置分类器。

### 3.3 谁持有通道与 Socket

![对象所有权：应用拥有通道，通道和候选保活 SharedUdpSocket](figures/v3/05-ownership-transport-channel.png)

| 时点 | 持有与转移 |
|---|---|
| 路径确认期间 | 发布流程临时持有待交付通道；候选引用保活实际 Socket |
| 成功回调期间 | TraversalResult 临时持有 unique_ptr，业务将其移动到连接对象 |
| 成功回调之后 | 业务独占通道；Agent 不持有它，也不参与逐包收发 |
| 通道关闭 | 释放本通道路由及强引用，不影响同 Socket 的其他通道 |
| 最后一个候选/通道退出 | 停止底层接收并关闭 Socket，等原生操作排空后析构 |
| Executor | 应用拥有，必须活到以上清理完成；引用计数不能代替事件循环继续运行 |

路由登记不能永久强持有通道句柄，接收回调不能与 SharedUdpSocket 形成永久环。内部操作可以临时保活清理状态，完成后释放。业务未接走成功结果中的句柄会触发关闭请求；确定性关闭仍须等待 async_close，不能把丢弃 unique_ptr 当成排空屏障。

## 4. 模块划分与核心类

### 4.1 模块总览

![模块划分与每个模块的核心类](figures/v3/02-modules-transport-channel.png)

图和下表包含已实现基础类型与后续 P2P 规划；base 原有能力和本地新增扩展区分记录。M1 已实现公共 ID、NetworkContext、安全随机源和定时采样 NetworkMonitor。核心类是职责落点，不要求为每个职责再建一层接口或单独动态库。

| 模块 / 目录 | 核心类或组成 | 对外产物 / 职责 | 直接依赖 |
|---|---|---|---|
| p2p_agent / p2p/agent | Agent、TraversalTaskManager | Config、ConnectOptions、Callbacks、TraversalResult；组装、授权、事务终态 | punch、core、base |
| p2p_punch / p2p/punch | PunchCoordinator、PunchPolicy、PunchStrategy、PathValidator、PunchListener、PortPredictor、ProbeBudget | 策略、探测、路径验证和候选确认；编解码 Probe 协议 | nat、socket_pool、core、base |
| p2p_nat / p2p/nat | DetectNatType、ProbeNatBehavior、Analyze、NatCache | NatDetectionResult、StunProbeResult、NatInfo；网络行为检测、样本分析与缓存 | stun、core、base |
| p2p_stun / p2p/stun | StunClient、StunServer、StunCodec、StunTransaction | StunInfo、StunBindingResult；编解码、事务、Binding/RFC 5780 探测 | core、base |
| p2p_socket_pool / p2p/socket_pool | SocketPool、UdpSocketPool | PunchCandidate；候选容量、事务关联、补充、回收 | core、base |
| p2p_core / p2p/core | TransportChannel、SharedUdpSocket、DatagramDispatcher、PendingPackets、NetworkContext | 公共 ID、路由、通道、必要暂存、共享生命周期 | base |
| p2p_portmap / p2p/portmap（可选） | PortMapper（规划） | 后续主动端口映射候选；具体协议实现待选 | core、base |
| base / base | Executor、EventLoop、base::coro、Timer、UdpSocket、DnsResolver、BufferPool、状态/地址/时间/日志 | 通用运行时与 IO；本地新增 NetworkMonitor 和安全随机源 | C++20、corral、系统库，可选 fmt |

### 4.2 依赖方向

![模块依赖图：p2p_core 只依赖 base，Agent 位于组装层](figures/v3/03-dependencies.png)

所有 P2P 模块可以直接使用 base::base，base 不引用任何 P2P 头文件。core 不能反向依赖 stun/nat/punch/agent：DatagramDispatcher 只提供消费者注册和路由机制，STUN/Probe 解析器由上层注册。Agent 放在顶部，避免“算法依赖 core 的 Shared IO，而 core 又依赖算法”形成循环。

完整应用链接 **P2P::agent**；仅需要已实现的通道机制链接 **P2P::core**；NAT 工具链接 nat 及其传递依赖，不要求 Agent。

### 4.3 类型与文件归属

| 类型 / 核心类 | 规划文件 | 说明 |
|---|---|---|
| TransportChannel | p2p/core/transport_channel.h/.cc | 公开通道，业务不能自行构造未验证路径 |
| SharedUdpSocket | p2p/core/shared_udp_socket.h/.cc | 内部共享 Socket；不向业务暴露原生对象 |
| DatagramDispatcher / PendingPackets | p2p/core/datagram_dispatcher.h/.cc、pending_packets.h/.cc | 同步分发和必要暂存 |
| ChannelOptions、DatagramClassifier | p2p/core/channel_options.h | P2P 通道路由配置；Socket 配置直接使用 base::SocketOptions |
| PeerId、TransactionId、SocketId、ChannelId、NetworkId | p2p/core/ids.h | P2P 语义的公共值类型 |
| NetworkContext | p2p/core/network_context.h/.cc | 将通用网络快照关联到 P2P 网络代次 |
| NatInfo / StunInfo / PunchCandidate | 对应 nat / stun / socket_pool 公共头文件 | 不塞入 base 或无差别汇总到 core |
| Agent / TraversalTaskManager | p2p/agent/agent.h/.cc、traversal_task_manager.h/.cc | 后者只跟踪 P2P 事务，不重做 base 任务调度 |
| Config / Callbacks / TraversalResult | p2p/agent 对应公开头文件 | 顶层业务 API |
| Status、StatusOr、地址、时间、日志、数据报与批量结果 | base 现有公共头文件 | 直接复用，不重定义 p2p 版本 |

## 5. 建立路径、交付与退出流程

### 5.1 正常接入顺序

![从 Connect 到成功回调再到业务传输的时序](figures/v3/04-success-sequence-transport-channel.png)

1. 应用启动 base::Executor，在其所属线程创建 Agent，安装回调，调用 Start。
2. 应用调用 Connect(peer, options)，得到事务 ID；库开始检测/准备候选。
3. 使用者经 send_traversal_message 发送协调消息，将远端消息交回 HandleTraversalMessage。
4. 库在同一实际 Socket 上执行探测、双向挑战验证和候选确认，准备 Pending 路由。
5. 发布成功后调用 on_traversal_succeeded，业务接走 TransportChannel 并安装接收回调。
6. 业务通过通道握手和收发数据；原 Socket 不切换所有者、不重绑定、不新增接收者。
7. 业务结束时等待通道 async_close；整体退出顺序见第 5.4 节。

控制消息回调返回仅表示本地回调执行结束，不表示对端收到或准备完成。Socket 观察到的真实来源可能与 STUN 映射不同，须验证后才成为可用候选。

### 5.2 状态与成功裁决

![穿透状态、失败分支及成功边界](figures/v3/07-state-flow.png)

| 状态 | 退出条件 |
|---|---|
| Idle | 尚未开始任务 |
| Gathering | 本地 NAT/候选准备完成 |
| Negotiating | 远端授权及策略协调完成 |
| Punching | 双向验证成功，或预算内重试/失败 |
| PathReady | 同一候选确认、Pending 路由准备完成，等待原子发布 |
| Succeeded | 通道已发布并交付，控制事务结束 |
| Failed / Cancelled | 清理未发布资源，报告唯一失败终态 |

取消与发布在控制线程串行裁决。取消先发生则撤销 Pending；发布先发生则通道已归业务，后续 Cancel 无权关闭。重复 Connect 的拒绝/合并策略在 P0 明确，不暗中创建相同地址路由。

### 5.3 早到包、确认重传与失败

发送首个探测前注册控制消费者；SelectPunchListener 同样先登记观察者再响应。候选确认期间准备 Pending 路由，早到业务包只在确需留存时复制并受字节/包数限制；通道发布并安装业务接收回调后才交付。主动 StopReceive 后的新业务包丢弃计数，不无限积压。

Confirm 发出前可按预算切换候选；发出后对端可能已经发布，本事务只能重试同一选择或失败。成功后保留有界、无 Agent 引用的确认响应记录，支持对端重传。网络丢包可能导致一端发布、另一端最终超时；业务握手超时负责关闭该类孤立通道，不能保证两端原子成功。

握手失败、长期网络断开和自动重连属于业务策略；库不因业务握手失败自动继续旧事务的候选探测。

### 5.4 关闭顺序

![应用退出顺序及最后引用关闭规则](figures/v3/08-shutdown.png)

Agent::StopAsync 停止新事务、注销自己的控制订阅、取消并排空事务/回调/定时等待和池引用，返回后不再触发该 Agent 的回调；不关闭已交付通道。必要的短期确认记录及通道存活状态不得保活 Agent。

TransportChannel::async_close 停止本通道新提交和交付，注销路由，等待已受理发送与正在执行的回调结束并释放暂存。只能使用 base 支持的独立取消，不能关闭共享句柄来取消单通道，不能保证已受理数据绝不会发出。

最后一个候选/通道退出才触发底层 UdpSocket::Close+WaitClosed 或 async_close；实际排空后在所属线程析构。应用完成所有模块、通道和基础服务清理后，才 Stop/Join Executor。回调中不能阻塞等待自身退出。

## 6. 数据面与第三方 base 的边界

### 6.1 直接复用现有 IO

![收发路径：同步借用、按需留存和 base 有界发送队列](figures/v3/06-data-path.png)

| 能力 | 使用的 base API / 类型 | P2P 必要工作 |
|---|---|---|
| 创建 Socket | UdpSocket::Open(executor, options)，随后 Bind(address) | 保存唯一所有者，校验候选；Bind 失败也先关闭已 Open 对象 |
| 接收 | StartReceive(receive,error)，或唯一 async_receive_batch | 路由分发；两种底层接收方式不能竞争 |
| 发送 | SendBatch / async_send_batch；base::Datagram | 校验授权与路径，控制报文由发送任务持有 payload |
| 结果 | base::SendBatchResult / DatagramSendResult | 原样返回逐包 status、bytes、native_error，不建立另一套结果状态 |
| 地址/元数据 | base::SocketAddress、ReceivedDatagram、PacketInfo | 保留 scope、实际本地地址、TOS 和截断信息 |
| 队列/平台能力 | SocketOptions、SocketCapabilities、SocketFeature | 配置和查询，不重建发送调度器、缓冲池或 offload 实现 |
| 关闭 | Close+WaitClosed 或 async_close | 等待原生操作退出，之后才释放 Socket 与借用存储 |

同一 Socket 的 STUN、Probe 与业务都通过 SharedUdpSocket 调用 base，不直接 sendto 或启动第二个接收循环。接口不提供可替换 IO 工厂，也不引入 Asio 运行时。

### 6.2 接收是否复制：按实际生命周期决定

| 场景 | 数据处理规则 |
|---|---|
| 回调内解析 STUN/Probe 或同步处理业务 | 直接借用 payload；解析出的值可独立保存 |
| 回调内同步转交下一个消费者 | 直接借用，不因经过 core 就复制 |
| 按通道分组 | 可整理 ReceivedDatagram 描述符后构造 ReceiveBatch，不等于复制 payload |
| Pending 或 core 确需延迟处理 | core 仅复制需要留存的包，限制单通道和服务总量 |
| 业务异步队列、跨线程、长期保存 | 业务在回调返回前保存到其自有存储，避免 core 先复制一遍 |
| 直接使用 base 的唯一协程接收 | 视图到下一次接收被受理或 Close 前有效，在边界内处理可不复制 |

base 回调视图在回调返回后失效；复制描述符或将其放入 shared_ptr 不保活底层字节。默认通道采用同步回调，不承诺返回拥有存储的异步接收批次。Shared IO 不为一个消费者暂停整个 Socket 来延长借用期限。

必要暂存可复用 base::BufferPool，但它要求池和分配的操作/归还在创建线程、池活得比分配长；不能当作跨线程共享租约。业务自有副本的预算与生命周期由业务管理，core 只管理自己的 Pending 等存储。有效副本可跨 Socket 关闭保存，借用视图不能。

### 6.3 唯一接收入口与路由

DatagramDispatcher 按以下顺序查找**由上层注册**的消费者，每包最多交付一次：

1. 符合完整 STUN 格式、事务及允许来源的响应；STUN Server 另登记有预算的请求处理器。
2. 符合完整 P2P 探测头、事务 Token、来源和有效期的控制包/确认重传。
3. 按实际本地 Socket/地址/接口及已验证远端匹配的业务通道。

只匹配 magic 不足以认定控制包。core 不依赖 STUN/Probe 解析模块。非有效控制包按业务规则处理，接入方应排除其业务协议与保留控制格式的歧义。

首版一个地址元组默认只允许一个通道，重复登记拒绝。同一元组需要多个逻辑通道时，外部提供 DatagramClassifier，以 base::ReceivedDatagram 返回已注册 ChannelId，例如 QUIC CID 映射。分类器只能在已授权的路由组内运行，不得指向其他组；同步、非阻塞、不保留借用引用。共享该组的通道使用同一个分类器对象，冲突配置拒绝。

base 允许通配地址绑定，但 P2P 复用依赖实际目的地址：缺少 receive_destination 能力时只使用具体地址绑定。每包必需元数据缺失、负载截断或控制元数据截断导致路径信息不可靠时，丢弃/计数或拒绝对应路由，不能把通配地址当成已观察到的目的地址。

### 6.4 发送、背压和平台优化

发送方提供 base::Datagram，base 受理时复制描述符，**payload 仍由发送方保活到最终完成**，包括取消排空期间。core 不强制复制或接管业务缓冲；生成控制报文的任务保存自己的内容。通道 async_send_batch 的描述符和 payload 必须在其异步操作实际使用期间有效。

回调式受理失败不再调用 completion；受理成功才交付一次最终结果。core 的路径校验拒绝遵循同一规则。base 负责内部 would-block、部分发送和优化回退；P2P 不因批次总错误重发整批，成功或无法确认未提交的包不盲目自动重试。协议重传按自身事务、幂等和期限执行。

`UdpSocket::Pump` 在发送和接收阶段共享本轮发送完成回调的预算。回调内追加的发送可能在该回调返回后、同一轮 Pump 内完成。SharedUdpSocket 应在提交前准备好发送上下文，在完成回调中释放相应存储，不能假设下一轮事件循环才会收到结果。预算和重试由 base 管理。

Socket 配置直接使用 `base::SocketOptions`，由创建 Socket 的一方传给 `base::UdpSocket::Open`，无需增加 P2P IO 选项包装。Pending 是路径发布和业务订阅之间的接收暂存，属于 P2P 生命周期管理，其限制直接作为 Agent Config 的字段：

```cpp
// Selected fields of p2p::Config; other Agent settings omitted.
struct Config {
    base::SocketOptions socket_options;
    size_t max_pending_channel_bytes = 64 * 1024;
    size_t max_pending_channel_datagrams = 64;
    size_t max_pending_bytes_total = 4 * 1024 * 1024;
    size_t max_pending_datagrams_total = 4096;
};
```

以上 Pending 数值是可配置初值，不是性能结论。创建 P2P IO 服务时，将限制值传给 core 的暂存管理，统一约束该服务内所有 SharedUdpSocket 的 Pending 总量；单通道限制由对应暂存队列执行。core 保存限制值及计数状态，不借用 Agent Config，也不因 Agent 停止而丢失已交付通道尚未排空的暂存状态。

SocketOptions 中 max_pending_send_batches、max_pending_send_bytes、receive_budget、批量、元数据与 offload 配置维持 base 原义。多个通道复用一个 Socket 时不能各自改变冲突的 Socket 选项。Pending 限制不控制 base 发送队列，也不另设 IO 调度配置类型。

队列满时直接返回 base 的 ResourceExhausted，core 不另建通用等待队列、flush 定时器、跨通道合批或忙重试。探测包数、速率、期限由 ProbeBudget 在提交前检查，属于协议限制。base 共享 FIFO 不保证控制优先或严格通道公平；混合流量实测不足时先在 base 明确通用改进，再接入。

| 平台 | 当前 base 路径 | P2P 验证重点 |
|---|---|---|
| Windows | 默认 IOCP；可选 WFMO；按能力启用 USO/URO | 原生完成/取消/排空及回退 |
| Linux / Android | epoll、sendmmsg/recvmmsg、可选 GSO/GRO | 固定缓冲的槽数、部分发送和能力开关 |
| macOS | kqueue、POSIX UDP | IPv4/IPv6、元数据、批量契约与关闭 |

当前 base 不提供任意平台 Generic 回退。每个 Socket 的固定接收缓冲为 65,535 字节；max_receive_packet_size、receive_batch_size 与 coalescing 共同约束批次。默认保留完整单包容量，不为提高批次数静默缩小包长。优化和底层缓冲始终由 base 管理，性能必须实测。

## 7. NAT 检测、候选资源与穿透策略

### 7.1 STUN 与 NAT 检测

StunClient/Server 支持 UDP Binding 编解码、96-bit 事务 ID、XOR-MAPPED-ADDRESS、来源/响应校验与超时重传。RFC 5780 Mapping/Filtering 探测需要服务器具备两个公网 IP/端口组合及 OTHER-ADDRESS、CHANGE-REQUEST 等能力；普通 STUN 服务不能据此完成完整分类。

StunInfo 保存 host 与 port（默认 3478），不是 NAT 检测结果。host 可为域名或 IP 字面量，不含协议前缀/端口；服务器端口不能为零。地址直接复用 base::IpAddress/SocketAddress，域名通过 base::DnsResolver 解析。P2P 在外部输入边界检查地址初始化、地址族、scope、端口和候选策略，不假定值类型构造器替业务完成这些检查。

#### 7.1.1 NAT 检测结果与接口

两个 `DetectNatType` 重载按第二个参数的类型区分。传入单个 `Address` 时，协程返回 `NatInfo`。传入 `std::vector<Address>` 时，协程返回 `NatDetectionResult`，即使向量里只有一个地址也会保留逐目标记录。

| 类型 | 范围 | 职责 |
|---|---|---|
| [NatDetectionResult](../p2p/nat/nat_detector.h#L164) | 一轮检测 | `nat_info` 保存汇总结论，`probe_results` 保存各主目标的探测结果。另记录有效目标数、不同回复来源数、本地端点和公网 IP 是否一致，以及额外 Socket 的补测信息 |
| [StunProbeResult](../p2p/nat/nat_detector.h#L148) | 一个去重后的 STUN 主目标 | `target` 标识目标，`initial_binding` 保留首次请求结果，`response_sources` 记录采信的回复端点，`nat_info` 保存该目标的行为与映射，`unstable_binding` 标记最终复核失败 |
| [NatInfo](../p2p/nat/nat_detector.h#L87) | 单目标或整轮的 NAT 信息 | 通过 `nat_type()` 按当前字段计算分类。整轮类型从 `result.nat_info.nat_type()` 读取，逐目标信息从 `result.probe_results[i].nat_info` 读取。缓存只保存 `NatInfo` |

`ProbeNatBehavior` 按输入顺序为每个有效且不重复的目标创建一条 `StunProbeResult`。超时或复核失败的记录保留在 `probe_results` 中供诊断。汇总时只统计仍有映射的记录，`valid_target_count` 统计有效主目标，`distinct_source_count` 统计这些记录中去重后的回复端点。整轮 `nat_info.mapped` 取首个有效主目标的映射。

#### 7.1.2 行为分类与端口补测

| NatInfo 信息 | 用途 |
|---|---|
| MappingBehavior：Unknown / EndpointIndependent / AddressDependent / AddressPortDependent | 判断目标相关映射 |
| FilteringBehavior：Unknown / EndpointIndependent / AddressDependent / AddressPortDependent | 独立记录过滤行为 |
| `local`、`mapped`、`destination_dependent` | 记录本地端点、公网映射及目的相关性。无法区分 ADM 与 APDM 时，仍可能确认映射随目标变化 |
| `allocation.kind`、`allocation.stride`、`allocation.confidence` | 记录端口分配模式、步长与置信度 |
| `network`、`detected_at` | 记录网络代次和检测开始时间，供缓存校验 |

主探测在同一 Socket 上先完成所有目标的过滤测试，再主动访问备用端点测试映射。多目标重载在确认目的相关、至少两个主目标有效且本地为 IPv4 时，尝试用第二个 Socket 补测端口方向。`extra_target` 和 `extra_binding` 单独保存最后一次尝试，补测可以修正 `nat_info.allocation`，不替换主映射，也不增加主目标或来源计数。详见 [NAT 检测源码解析](analysis/nat_detection_cn.md)。

响应不足返回 Unknown，不能凭单次超时判定 UDP Blocked。接口、地址或路由变化使缓存失效，已发布通道的迁移仍由业务决定。

PortAllocationDetector 只分析样本；PortPredictor 输出候选与置信度。处理递增/递减、固定步长、多公网 IP、边界、跳变、映射变化及过期，预测失效则回退，禁止无限扩展探测范围。

### 7.2 SocketPool 与探测入口

SocketPool 定义候选容量、事务登记、等待候选、取消和停止；UdpSocketPool 保存 SharedUdpSocket 引用。PunchCandidate 描述协议、SocketId、地址与有效期，不携带原生句柄所有权。

PunchCoordinator 通过候选接口取资源，通过 UDP 专用 UdpProbeSender 提交 `span<const base::Datagram>` 并取得 `base::SendBatchResult`。UdpProbeSender 在 punch 中实施事务授权、目标范围与 ProbeBudget 检查，然后调用 core 的 SharedUdpSocket。Pool 只管理资源，不负责策略；core 不理解穿透授权协议。

向整个候选池探测通过遍历各 Socket 分别提交，不能把多 Socket/多端口发送称为一个 GSO 批次。未选中候选释放事务规则后可复用或关闭；成功 Socket 仍由 SharedUdpSocket 持有，可能继续服务其他通道。

同一端口预测域的客户端和服务端共享异步流程互斥，覆盖完整采样与探测；串行 Post 不能避免协程交错污染端口分配。优先使用独立探测 Socket，无法隔离业务干扰时降低置信度或回退。

### 7.3 策略范围

| 本地 / 远端 | 公网 | NAT1/2/3 | Easy Sym | Hard Sym |
|---|---|---|---|---|
| 公网 | D | D | D | D |
| NAT1/2/3 | D | C | S | S |
| Easy Sym | D | S | E | F |
| Hard Sym | D | S | F | F |

D：先验证直连；C：普通双向打洞；S：单对称有界打洞；E：双可预测对称打洞；F：失败或交由外部选择备用路径。表格是策略选择范围，不是成功率承诺。

| 策略核心实现（规划） | 处理方式 |
|---|---|
| DirectStrategy | 验证公网/LAN/IPv6 候选，不能仅凭地址存在判为可达 |
| ConeToConeStrategy | 保持实际 Socket，双方协同探测并验证 |
| SymToConeStrategy | 使用稳定 Cone 映射与对称侧候选池，按置信度预测或有界探测 |
| EasySymToEasySymStrategy | 交换准备状态、基础映射与等待参数，协同候选池探测 |
| PunchPolicy | 根据双方 NAT/过滤行为、信息有效期及预算选择/回退策略 |

只向已认证、已授权 Peer 的候选执行有界探测。单边 Connect 必须能推进；只有同时发起时才按确定性 Peer ID 规则消除角色冲突，不能因 ID 大小让单边发起无人负责。

## 8. 外部协调消息与路径验证协议

### 8.1 两条不同的消息路径

![外部控制消息经使用者发送与交回](figures/03-message-exchange.png)

| 消息 | 实际传输方 | 接口 / 规则 |
|---|---|---|
| TraversalMessage 请求/响应 | 外部应用的已认证消息通道 | send_traversal_message → 外部发送；HandleTraversalMessage → P2P 输入 |
| STUN、Probe/Ack、Confirm/ConfirmAck | P2P 通过 SharedUdpSocket/base UDP | 在实际候选 Socket 上收发 |
| 业务握手与数据 | 业务通过 TransportChannel | 不经过 Agent 事务状态机，不由库添加业务头 |

```cpp
using SendTraversalMessageCallback =
    std::function<void(const PeerId&, TraversalMessage)>;
// Input remote_peer must come from the authenticated external channel.
void HandleTraversalMessage(const PeerId& remote_peer,
                            TraversalMessage message);
```

发送回调不阻塞网络线程；异步发送保存/移动消息并复制需要留存的 Peer ID。外部负责序列化、传输、对端认证和版本兼容；库检查方向、状态、事务、候选范围及有效期。外部实际发送失败的通知接口在 P0 锁定，不能仅依赖回调返回推断送达。

### 8.2 穿透协调消息

TraversalMessage 包含 transaction_id、request_id、128-bit session_token、type、kind（Request/Response）、local_peer、remote_peer 和 variant payload。transaction_id 关联整个穿透，request_id 区分多次调用。响应回显事务、请求和操作，反转发送/接收方；校验 type/kind/payload 一致。

| 操作 | 请求对端执行的动作及主要参数 | 成功响应 |
|---|---|---|
| `SelectPunchListener` | 选择监听 Socket；携带 `force_new`、`prefer_port_mapping`，并关联打洞事务 | `listener_mapped_addr`；确认事务关联 |
| `SendPunchPacketCone` | 从指定监听 Socket 向 `dest_addr` 发包；携带每批包数、批次数和批次间隔 | 空响应，对应 EasyTier 的 `Void` / `()` |
| `SendPunchPacketEasySym` | 向对方公网 IP 的预测端口范围发包；携带 `listener_mapped_addr`、`public_ips`、`base_port_num`、`max_port_num`、`is_incremental` | 空响应，对应 EasyTier 的 `Void` / `()` |
| `SendPunchPacketHardSym` | 按有界端口探测算法发包；携带 `listener_mapped_addr`、`public_ips`、`port_index`、`round` | `next_port_index`，供下一轮继续探测 |
| `SendPunchPacketBothEasySym` | 为双可预测对称 NAT 准备候选池并安排发包；携带 `udp_socket_count`、`public_ip`、`dst_port_num`、`wait_time_ms` | `is_busy`、可选的 `base_mapped_addr` |

SendPunchPacketHardSym 用于单对称场景，不承诺双 Hard Symmetric 可打通。max_port_num 等字段保留参考实现的数量语义，不能直接误当最大端口号。所有包数、端口范围、Socket 数和期限仍受本地预算约束。任一操作返回成功只代表请求完成/接受，不代表 UDP 路径成功。

重复请求不重复启动发包；可重发有界缓存响应。取消/超时后迟到结果不能推进状态。Cancel 是本地取消，对端已接受的请求按自身预算结束，不假定存在远端立即取消消息。

远端 NAT/候选由 ConnectOptions 提供，不属于这五类操作；信息获取方式由外部定义。首个入站请求经 on_incoming 授权后才能探测。Token 由逻辑发起方生成，经已认证控制通道关联到 Peer，响应方回显绑定，重复请求不得更换。

### 8.3 UDP 双向验证与候选确认

![Probe 固定头与事务关联字段](figures/09-probe-header.png)

固定头共 42 字节（不含 UDP/IP Header）：Magic 4、Version/Type 各 1、Flags 2、Length 2、Transaction ID 16、Session Token 16；按网络字节序序列化，不直接发送 C++ struct。Length 表示完整控制报文长度。第一版定义以下固定头之后的负载，全部整数为网络字节序，解析器须按类型检查精确长度：

| Type | 负载 | 处理规则 |
|---|---|---|
| Probe | path_id（8 字节）+ challenge（16 字节） | path_id 由逻辑发起方在本事务内分配，不复用；challenge 为每次路径验证生成的随机值 |
| Ack | path_id（8）+ echo_challenge（16） | 从实际收到 Probe 的本地 Socket 返回原挑战；只接受本端仍在等待的挑战及匹配来源 |
| Confirm | path_id（8）+ selection_nonce（16） | 发起方在本地双向验证完成后提出路径，响应方也检查自己的验证结果；同一事务只接受一个选择 |
| ConfirmAck | path_id（8）+ echo_selection_nonce（16） | 响应方验证本地双向探测完成、准备 Pending 路由后应答，再发布本地通道；发起方匹配应答后发布 |

各类型均为 66 字节，Magic、类型数值和错误码由实现前的协议常量表锁定，不能根据 C++ enum 内存布局生成。事务与 Token 在已认证的穿透消息关联信息中建立：逻辑发起方生成 Token，响应方回显并绑定授权 Peer，重复请求不得更换 Token。这不增加第 8.2 节的操作种类，但属于本文相对 EasyTier 的消息封装扩展；每个请求/响应的公共字段 `session_token` 包含该关联信息。

每条路径两端都发送自身挑战并验证回显；仅收到对方 Probe 不代表双向验证完成。逻辑发起方发出的 path_id 与实际 Socket/地址组合绑定，响应方只针对收到它的候选应答。Confirm 重传使用同一 nonce，ConfirmAck 必须幂等；成功后保留与事务重试期限一致的有界响应记录。确认超时后只能在原预算内重试或失败，迟到消息不得重新发布已取消事务。有限丢包网络无法保证两端同时宣告成功；一端已发布、另一端最终超时的情况由业务握手超时关闭处理，不能宣称实现分布式原子提交。此协议是新的设计，不与 EasyTier 原版 UDP 协议互通。

安全随机数使用系统能力，例如 Windows BCryptGenRandom、Linux getrandom 等；不依赖 SSL 库。随机 Token 不是密码学身份认证，也不保护对抗在途攻击；外部必须提供经过认证的信令及真正的业务握手。可选的报文验证回调可调用外部已有安全能力，核心自身不实现密码学算法。未授权来源不应触发大流量回复；限制候选、通道、包速率、重试和资源上限。STUN MVP 仅支持无需认证的 Binding Discovery；MESSAGE-INTEGRITY 等能力可由外部扩展接口提供。

本段保留此前协议设计，数值常量及完整错误表仍须在 P0/P6 实现前固定。协议解析由 punch 负责，注册到 core；不把 P2P 报文定义加入 base。

## 9. 公开控制 API、运行时与工程接入

### 9.1 Agent 控制入口

以下为职责接口草案，完整受理错误及类型定义在 P0 锁定；成功交付与通道 API 以第 2 章为准：

```cpp
class Agent {
public:
    static std::unique_ptr<Agent> Create(
        const Config& config, base::Executor& executor);
    virtual ~Agent() = default;
    virtual void SetCallbacks(Callbacks callbacks) = 0;
    virtual void Start() = 0;
    virtual void DetectNat() = 0;
    virtual NatInfo GetNatInfo() const = 0;
    virtual TransactionId Connect(const PeerId& remote_peer,
                                  const ConnectOptions& options) = 0;
    virtual void HandleTraversalMessage(
        const PeerId& remote_peer, TraversalMessage message) = 0;
    virtual void Cancel(const TransactionId& transaction_id) = 0;
    virtual Statistics GetStatistics() const = 0;
    virtual base::coro::Task<void> StopAsync() = 0;
};
```

Callbacks 包括 send_traversal_message、on_nat_changed、on_traversal_succeeded、on_failed、on_state_changed 和 on_incoming。Config 包括 local_peer_id、stun_servers、直连/IPv6/对称探测开关、max_parallel_punches、connect_timeout、直接复用的 base::SocketOptions socket_options，以及第 6.4 节的 Pending 限制字段。ConnectOptions 包括远端 NAT/直连候选及有效期、ChannelOptions。入站授权返回是否接受及本地通道配置。

ChannelOptions 包括 ChannelId 与可选 DatagramClassifier。id=0 由 IO 服务分配非零 ID；使用自定义分类器时应用提供非零 ID。服务内 ID 重复或同组分类器冲突拒绝。查询与状态快照在所属线程完成，外部经 Executor 进入；业务回调不可阻塞。

### 9.2 第三方 base 基线

顶层 base/ 已克隆自 [aegix-oss/base](https://github.com/aegix-oss/base.git)。当前文档核对基线为 `865d85074eda19c38caf10bac5bf79e01de384c0`，corral 固定提交为 `e9ece78359266efa79fb83a4947cf648f4779fb8`。升级需记录提交及本地扩展，不自动覆盖 checkout。

| 当前已有 | P2P 接入方式 |
|---|---|
| base::Executor / EventLoop | 一个 P2P IO 服务使用一个执行线程；Start() 工作线程，Run(callback) 当前线程 |
| base::coro / corral | 结构化任务和取消；Spawn(function,args...) 提交根任务，有值任务在内部等待 |
| Timer / 时间 | EventLoop::CreateTimer、SetDeadline/Cancel/async_wait；使用单调时钟 |
| UDP / DNS | base/network 下现有 API，资源与回调在所属线程关闭排空 |
| 状态/地址/日志 | Status/StatusOr、IpAddress/SocketAddress、时间、logging 直接复用 |
| 发送队列与优化 | 直接复用，不因移入 P2P 而重复实现 |

#### 调度与时间语义

`EventLoop` 通过 [TaskProcessor](../base/task_processor.h) 组合 `TaskScheduler`、`DelayedTaskScheduler` 和 `TimerScheduler`。即时任务单独排队，一次性延迟任务与可复用定时器按同一个截止时间堆排序。P2P 使用以下公开入口，调度器由 base 持有。

| 需求 | 入口及返回值 | 调用约束 |
|---|---|---|
| 即时任务 | `EventLoop::PostTask()` → `ScopedTask` | 协程使用 `co_await executor.Yield()` 让出执行权，走即时队列，无固定延迟 |
| 一次性延迟 | `EventLoop::PostDelayedTask()` → `ScopedDelayedTask` | 零或负延迟按 500 微秒调度，正延迟保持原值 |
| 协程等待 | `Executor::WaitFor()`、`WaitUntil()` | 使用一次性延迟任务。非正时长或已到期的有限截止时间同样按 500 微秒调度，`Timestamp::Zero()` 无效 |
| 重复采样及重设截止时间 | `EventLoop::CreateTimer()` → `StatusOr<std::unique_ptr<Timer>>` | 使用所属循环的单调时钟。`SetDeadline(now)` 延后交付，不经过上述 500 微秒转换。定时器触发后需要显式重设 |

`ScopedTask` 和 `ScopedDelayedTask` 析构时会取消待执行任务，需要独立执行时显式 `Detach()`。`StopAcceptingTasks()` 停止接纳并取消待执行的一次性任务，已创建的 Timer 仍可用于排空。关闭期间需要恢复挂起协程的组件应在启动时准备好通知资源。必须在 EventLoop 关闭前完成排空。

P2P 要求 BASE_ENABLE_COROUTINES=ON；base 独立使用仍可关闭协程。启动成功或处于 Run 期间才允许 Post/Invoke/Spawn。调用 Stop/Shutdown 前先停止生产者并等提交返回，Debug 检查不是关闭同步机制。Invoke 不用于阻塞等待循环内协程。

各模块使用独立任务作用域，Shared IO 不借用 Agent 的事务寿命。异步 Socket/DNS 清理在 `coro::try_(...).finally(...)` 中等待 async_close；取消请求、句柄析构不能替代原生排空。Shutdown 是协作式取消，Join 只等待线程；应用按第 5.4 节先清理再停止。日志在工作启动前注册，所有调用结束后解除。

#### 9.2.1 协程依赖与命名空间约定

libp2p 的库代码、示例和测试统一通过 `#include "base/coroutine/coroutine.h"` 使用 base 导出的协程接口。由 base 管理 corral 依赖。base 以外的代码不得直接包含 `corral/` 下的头文件或使用 `corral::`。

| 文件 | 写法 | 项目示例 |
|---|---|---|
| 头文件 | 使用完整名称，如 `base::coro::Task<T>`、`base::coro::Event`。不在头文件中声明 `coro` 别名，避免影响包含方 | [SharedUdpSocket](../p2p/core/shared_udp_socket.h) |
| 使用协程的 `.cc` 文件 | 在文件内声明 `namespace coro = base::coro;`，统一写作 `coro::Task<T>`、`coro::Event`、`coro::allOf`、`coro::anyOf` | [NAT 并发采样](../p2p/nat/nat_detector.cc)、[STUN 超时等待](../p2p/stun/stun.cc) |

### 9.3 本地新增到 base 的通用能力

| 模块 | 当前契约 | P2P 使用位置 |
|---|---|---|
| base/network/network_monitor.h/.cc | 接口/地址/路由快照及变化订阅；拥有型快照、通知合并、generation；关闭后等待通知/回调排空 | NetworkContext 关联网络代次；NatCache 失效；Agent/punch 决定重试 |
| base/random.h/.cc | `Status FillSecureRandom(std::span<std::byte>)`，仅完整填充才成功，失败时丢弃全部输出 | 已用于 `GenerateTransactionId`。后续用于 STUN 96-bit ID、P2P Token、挑战及 nonce |

两项均为本地扩展。`FillSecureRandom` 同步调用系统随机源，无需 Executor。系统库由 base 声明，事务 ID、Token 格式及失败后的业务决策归 P2P。平台限制和验证范围见 [M1 记录](m1_implementation.md)。

`GetNetworkSnapshot()` 同步枚举本机接口、地址和可见路由，返回的 `generation` 为 0。`NetworkMonitor::snapshot()` 读取已启动监控器的缓存。只有监控快照可交给 `NetworkContext`，首代为 1，网络变化和采样失败后的恢复都会推进代次。采样失败期间缓存查询返回 `Unavailable`。两次采样之间的短暂变化可能遗漏，路由可读性由 IPv4、IPv6 两个标记分别表示。

`NetworkMonitor::Core` 的模式从 `kIdle` 进入 `kCallback` 或 `kCoroutine`，启动失败保留 `kIdle`，关闭后进入 `kClosed`。`Start(callback)` 在所属线程同步交付初始快照。两种模式共用采样 Timer，协程模式另用已创建的通知 Timer 交付结果，保证停止接纳任务后仍能完成关闭。`WaitClosed` 等当前交付退出，允许回调中释放监控器。

快照类型统一使用 `base::NetworkSnapshot`。`BASE_ENABLE_COROUTINES=ON` 时，NetworkMonitor 另外提供 `async_wait_change()` 和 `async_close()`：首次等待启动采样并交付初始快照，后续等待消费变化或错误；无等待者时只保留最新结果。协程模式与 `Start(callback)` 互斥，同一对象只允许一个未完成的变化等待。取消等待解除登记但保留采样；关闭使未完成的等待返回 Cancelled，`async_close()` 等交付排空后才结束，允许在 finally 中清理。关闭协程开关时不暴露这些 API，回调模式仍可独立使用。

### 9.4 源码构建与目录

| 目录 / target | 内容 |
|---|---|
| base/ → base::base | 第三方基础库及通用扩展，保留上游目录布局 |
| p2p/core/ → p2p_core / P2P::core | 第 4.3 节通道、路由、公共类型 |
| p2p/stun、nat、socket_pool、punch | 对应算法和资源模块 |
| p2p/agent/ → p2p_agent / P2P::agent | 完整接入 API 与组装 |
| p2p.h | 仅汇总实际已交付的 P2P 公开头文件 |
| tests/、examples/ | P2P 契约、网络集成及业务接入示例 |
| docs/figures/v3/ | 本版 PNG，脚本 render_design_v3_figures.ps1 可重生成 |

根 CMake 链接 `base::base`，`p2p.h` 汇总已交付的 P2P 头文件。`p2p_core` 已包含 IDs 和 NetworkContext，TransportChannel/SharedUdpSocket 在 P4 实现。网络头文件位于 `base/network/`，即时与延迟任务句柄分别定义在 `base/task.h` 和 `base/delayed_task.h`。

协程构建通过上游 CMake 在构建目录应用 MSVC 或 Clang 兼容处理，再生成包含协程帧缓存的 `corral-frames` 头文件。固定提交的 corral 源码保持原样。

应用通过 `add_subdirectory(libp2p)` 引入源码。libp2p 优先复用父工程中启用协程的 `base::base` 或 `base`，缺失时通过 [base.cmake](../cmake/base.cmake) 拉取固定版本。独立 base 支持协程 ON/OFF。

```powershell
# Existing standalone base entry point; replace the local corral path.
cmake -S base -B build/base-v3 -DBASE_ENABLE_COROUTINES=ON -DBASE_BUILD_TESTS=ON -DBASE_BUILD_EXAMPLES=ON -DFETCHCONTENT_SOURCE_DIR_BASE_CORRAL=E:/path/to/corral
cmake --build build/base-v3 --config Debug
ctest --test-dir build/base-v3 -C Debug --output-on-failure

# Regenerate the PNG diagrams on Windows.
powershell -NoProfile -ExecutionPolicy Bypass -File docs/render_design_v3_figures.ps1
```

未提供离线 corral 源时，base 的 FetchContent 可能获取固定版本；离线/CI 必须提前准备匹配提交。依赖为 C++20、异常支持、corral、系统库及可选 fmt，不引入 Asio、SSL、Boost、Protobuf、HTTP/WebSocket 或 QUIC 核心依赖。源码接入与构建命令见 README。

## 10. 验证门槛、状态与待定项

### 10.1 当前设计已明确的决定

| 决定 | 结果 |
|---|---|
| 用户成功交付 | TraversalResult + unique_ptr<TransportChannel>，业务独占句柄 |
| 通道语义 | 首版 UDP 数据报；业务握手、可靠性和长期策略外置 |
| 运行时和 IO | 第三方 base；全模块可依赖，base 不反向依赖 P2P |
| 数据路径 | 同步借用分发、按需留存；复用 base 类型/队列/结果/优化 |
| 对象生命周期 | Agent 可先停；通道/候选保活 SharedUdpSocket；最后引用排空 Socket |
| 模块边界 | core 提供公共机制，agent 顶层组装，算法向 core 注册消费者 |
| 图示 | 正文架构与关键流程均引用 PNG；生成源与图片一并维护 |

### 10.2 必须验证的契约

| 验证组 | 必须覆盖 |
|---|---|
| 成功交付 | 仅在双向验证、同一路径确认和发布后交付非空通道；一次终态；业务可以立即订阅/发送 |
| 取消与发布 | 竞争串行裁决；发布后取消不撤销通道；迟到响应不复活已结束事务 |
| 所有权 | Agent Stop 后业务继续收发；同 Socket 多通道相互隔离；最后引用触发实际排空，无引用环 |
| 接收与复制 | 同步路径不复制 payload；Pending/业务异步按需保存；视图不逃逸，不重复复制 |
| base 发送契约 | 受理拒绝无回调、接受后一次完成；部分成功不整批重发；payload 活到最终完成 |
| 路由与授权 | STUN/Probe/业务最多交付一次；错误来源/Token/分类器拒绝；通配及元数据限制有效 |
| 背压与公平性 | base ResourceExhausted 透传；Pending 单通道/总量有界；混合负载实测，不假定控制优先 |
| 路径协议 | 单向可达不能成功；Confirm 丢失可幂等重试；发出后不切换候选；角色冲突处理正确 |
| NAT 与策略 | Mapping/Filtering、分配步长、样本过期、网络切换、Cone/Sym 组合和预算内失败 |
| 控制消息 | 五类请求/响应、去重、忙碌/错误、重复/迟到、本地取消后远端继续发包 |
| 基础扩展 | 随机源失败不降级；网络监控一致快照、重复通知、关闭竞争和失败路径 |
| 源码接入 | base 协程 ON/OFF、P2P 依赖检查、公开头文件、源码接入；四平台分别报告覆盖 |

真实网络覆盖家庭、企业、移动、CGNAT 和 IPv6；记录检测/打洞耗时、成功率样本与分布、Socket 峰值、丢包、内存和 CPU。性能基准对照普通/批量/offload、大小包、多通道/多 Socket，报告复制次数、PPS、吞吐和 P99 延迟，不能用分层图或上游报告推导性能。

### 10.3 实现前仍需锁定的事项

| 待定项 | 不影响的已定边界 | 落地阶段 |
|---|---|---|
| Connect/Create/Start 的受理错误形式、完整回调签名 | Connect 不返回成功通道；终态异步交付 | P0/P1 |
| 完整 Config/ConnectOptions/入站授权、错误码和统计字段 | 授权后探测、路径限制和一次终态 | P0/P6 |
| Probe 类型数值、Magic、版本与完整负载编码 | 第 8 章字段语义、挑战与确认流程 | P0/P6 |
| 最后句柄丢弃后的内部清理登记与统一等待入口 | Executor 必须持续运行到实际排空，不能泄漏后台强引用 | P0/P4 |
| base 源码接入与 NetworkMonitor 平台覆盖 | base 独立、不引用 P2P，数据生命周期不变 | P1/P3 |
| FIFO 混合流量是否需要通用优先级扩展 | 首版不在 core 新建发送运行时 | P4/P10 |

实施顺序保持 P0～P10，见[实施计划](libp2p_implementation_plan.md)。原 45～77 人日仅作未验证的历史粗估，待 P1/P3 接入原型后重新估算剩余工作，不用重复实现 base 的工时支撑排期。

### 10.4 参考与历史边界

- [当前 base 使用说明](../base/README.zh-CN.md)、[UDP 接口](../base/network/udp_socket.h)、[数据报契约](../base/network/udp_packet.h)、[协程契约](../base/coroutine/README.md)。
- EasyTier 用于检测、候选池与穿透策略机制参考；此前本地提交记录为 `0d9c52b169dc2112687ddefcf571cd01d383193c`。五类操作名称保留对应关系，本项目外部封装和 Probe 确认协议仍为独立设计。
- rquic、MsQuic、QUICHE 仅作 datapath 与生命周期参考，不是链接依赖，不按其 API 重做 base。
- 旧 M1、Asio/Timer 报告、base_tmp 和旧配图保留为历史，本版只以正文引用的图片与契约为准。第三方代码实际复用前核对许可证及固定版本。

M1 的实际构建和测试结果见实现记录；本文中的后续模块、穿透成功率与平台性能不能据此推断已经验收。设计正文、实施计划与 PNG 图继续随实现同步。
