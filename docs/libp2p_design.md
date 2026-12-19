# libp2p 设计方案

## 应用入口与总体架构

一个 `PeerConn` 表示与一个固定远端参与者的逻辑连接。使用 `p2p/peer_conn.h`，链接 `P2P::p2p`。例如 A 与 B、C 通信，应用分别创建到 B 和 C 的两个实例。用户列表、实例去重、认证信令分发和重连策略由应用决定。库不提供用户管理器。

```text
应用 A
 ├─ PeerConn(B) ── 自己的 Agent 和信令入口
 │              └─ 到 B 的 TransportChannel
 └─ PeerConn(C) ── 自己的 Agent 和信令入口
                └─ 到 C 的 TransportChannel
```

### SDK 接入与迁移

| 之前 | 现在 |
|---|---|
| `Create(config, executor)` | `PeerConn::Create(config, executor, remote)`，可在第四个参数传外部 NatCollector |
| `Connect(peer, options)` | `Connect(options)`，使用创建时绑定的身份 |
| `Send(peer, data, cb)` | `Send(data, cb)`，批量发送同样移除首个 PeerId |
| `IsConnected(peer)` 和 `ConnectionCount()` | `IsConnected()` 查询本实例，应用按需统计 |
| `async_disconnect(peer)` | `async_disconnect()` 关闭本次连接，允许重连同一个远端 |
| 节点整体停止 | 对每个实例等待 `async_stop()`，之后才能销毁执行器 |

### 所有权与事件顺序

1. `Config::local_peer_id` 是本地身份，`remote` 是远端身份。远端为空或等于本地时创建返回空指针。所有操作和回调均在所属执行器执行。每个实例独立创建 Agent，监听缓存、预算和统计按实例隔离。若共用外部 NatCollector，调用者负责启动和最终停止它。
2. 应用配置回调和信令发送器后调用 `Start()`。按经过认证的来源把入站信令交给对应实例。实例校验对端身份，再执行候选地址授权和入站许可，默认拒绝入站。
3. 主动或被动事务获准后，保存本地事务号并进入 Connecting。重复发起同步拒绝，双端同时发起沿用 Agent 的角色仲裁。失败时回到 Idle，向应用报告失败。
4. 成功后保存通道，进入 Connected，先通知 `on_connected`，再订阅接收并交付早到包。每个缓冲区对应一个 UDP 包，发送完成前保留载荷，接收视图仅在回调内有效。
5. `async_disconnect()` 取消建连或排空已连接通道。并发断开等待同一代事件。UDP 本地关闭不会自动通知对端。`async_stop()` 终止本实例并等待其底层关闭事件，其他实例可继续通信。

### 多通道管理（后续设计，当前阶段不实现）

当前每个 PeerConn 直接持有至多一条 TransportChannel。后续计划在同一参与者内部引入以下结构。

```text
PeerConn
 └── ChannelManager
      ├── ChannelSelector       通道选择策略
      ├── ChannelMonitor        通道质量监测
      ├── TransportChannel      传输通道
      └── TransportChannel      传输通道
```

ChannelMonitor 提供质量快照，ChannelSelector 给出选路建议，ChannelManager 负责执行切换和回收通道。详见 [ChannelManager 设计提案](channel_manager_design.md)。下文涉及应用接管 `TraversalResult::channel` 的内容适用于直接使用 `P2P::agent` 的底层调用者。

**修订日期** 2026-12-19

**M3 已完成本机双端闭环。** 两个 Agent 通过外部信令协商候选，验证 UDP 路径后移交通道。真实 NAT、跨主机与跨平台验收仍待完成。详见 [M3 接入与验证](m3_implementation.md)。

| 范围 | 可核对的实现或设计 |
|---|---|
| 已实现 | [通道与共享 IO](analysis/001-shared_udp_socket_cn.md)、[STUN 事务及服务端](analysis/002-stun_cn.md)、[NAT 检测](analysis/003-nat_detection_cn.md) |
| M3 已实现 | Agent、候选池、Direct 与 Cone、路径确认及通道交付。图中的后续策略仍属目标架构 |
| M3.7～M3.14 本机实现 | [执行层架构](#punch-architecture)、[NAT 策略](#easytier-policy)、[协程约定](#coroutine-execution) 已落地。[三种打洞时序](#punch-sequences) 目前执行 C，S 和 E 保留给 M4。验收范围见 [M3 接入说明](m3_implementation.md) |
| M4 及后续 | P7～P8 实现单对称与双可预测对称打洞，P9～P10 验证发布与性能 |

实施进度见 [实施计划](libp2p_implementation_plan.md)，历史验证范围见 [M1 记录](m1_implementation.md) 和 [M2 记录](m2_implementation.md)。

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

**应用通过 `PeerConn::Callbacks::on_connected` 收到 `ConnectionInfo`，随后可以直接通过该实例收发。** 其中记录事务号、通道号、实际地址、两端 NAT 类型、连接方法和耗时。底层 `Agent` 通过 `on_traversal_succeeded` 交付 `TraversalResult`，由 `PeerConn` 接管独占通道。以下详细描述底层交付契约。

[TransportChannel](../p2p/core/transport_channel.h) 已实现为保留 UDP 包边界的数据报通道。可靠传输、业务认证和业务握手由应用负责。

成功必须同时满足：

1. 在实际候选 Socket 上完成双向 Probe/Ack 挑战验证。
2. 对端确认的是同一候选路径，通道路由已成功发布。
3. 本事务进入唯一成功终态，交付非空通道；此后 Cancel 不得撤销该通道。

以下为目标接口，连接结果记录最终建立通道的方法。当前源码差异见 [类型迁移](#easytier-policy)。

```cpp
struct TraversalResult {
  TransactionId transaction_id;
  PeerId remote_peer;
  Address local_address;
  Address remote_address;
  NatType local_nat_type{};
  NatType remote_nat_type{};
  ConnectionMethod connection_method{};
  base::TimeDelta punch_duration = base::TimeDelta::FromMilliseconds(0);
  // Close the channel and await socket_closed before shutting down its
  // executor.
  std::shared_ptr<base::coro::Event> socket_closed;
  std::unique_ptr<TransportChannel> channel;
};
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

`Connect` 同步返回 `base::StatusOr<TransactionId>`。同步拒绝不产生终态回调，受理后只触发一次成功或失败回调。主动取消和停止分别报告 `kCancelled` 和 `kStopped`。

### 2.2 传输通道接口

下面摘自 [TransportChannel 的公开接口](../p2p/core/transport_channel.h#L23-L80)。`Create` 校验地址族、本地绑定和路由唯一性。调用方负责提供已验证的路径，当前工厂不执行远端握手。M3 在协议确认与业务交付之间管理这个句柄。

```cpp
class TransportChannel final {
 public:
  using ReceiveCallback = base::UdpSocket::ReceiveCallback;
  using ReceiveErrorCallback = base::UdpSocket::ReceiveErrorCallback;
  using SendBatchCallback = base::UdpSocket::SendBatchCallback;

  ~TransportChannel();
  TransportChannel(const TransportChannel&) = delete;
  static base::StatusOr<std::unique_ptr<TransportChannel>> Create(
      SharedUdpSocket::Ptr, base::SocketAddress local,
      base::SocketAddress remote, ChannelId requested_id = {});
  ChannelId id() const;
  base::SocketAddress local_address() const;
  base::SocketAddress remote_address() const;
  base::Status StartReceive(ReceiveCallback, ReceiveErrorCallback);
  void StopReceive();
  base::Status SendBatch(std::span<const base::Datagram>, SendBatchCallback);
  base::coro::Task<base::SendBatchResult> async_send_batch(
      std::span<const base::Datagram>);
  base::coro::Task<void> async_close();
  // ... 私有构造函数和通道上下文
};
```

| 能力 | 对业务的明确约定 |
|---|---|
| StartReceive | 两个回调都必须有效。首次订阅可在函数返回前同步交付早到包，重复订阅或关闭中拒绝 |
| 接收数据 | base::ReceiveBatch 借用视图，同步消费可不复制；需跨回调保存时由保留方安排副本 |
| StopReceive | 保留路由并停止向业务交付。暂停期间的包被消费并丢弃，恢复订阅时不会重放 |
| SendBatch | 检查已验证路径后交给 base；返回受理 Status，接受后恰好一次完成回调 |
| async_send_batch | 沿用 base 最终逐包结果；发送方保持 payload 有效到完成/取消排空 |
| 发送目标 | 远端必须与通道一致，禁止指定 `interface_index`。通配绑定必须填写与本地路径一致的 `source_address` |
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

```mermaid
flowchart LR
    App[应用] --> PC[PeerConn]
    PC --> A[Agent]
    A --> D[DirectConnector]
    A --> P[PunchConnector]
    A --> N[NatCollector]
    A --> S[Signalling]
    S <--> App
    PC -->|当前通道| C[TransportChannel]
    C --> U[SharedUdpSocket]
    U --> B[base UDP]
```

同一个 base Executor 驱动控制面和数据面。业务数据由 PeerConn 直接交给已绑定的通道，收发不经过 Agent 的事务状态机。

### 3.2 PeerConn、Agent、TransportChannel 与 SharedUdpSocket

| 对象 | 核心职责 | 关系与数量 |
|---|---|---|
| PeerConn | 提供应用 API、管理连接、分发数据和关闭 | 每个实例绑定一个远端，持有一个 Agent 和至多一条通道 |
| Agent | 组装模块、管理事务、处理外部控制消息、交付一次结果 | 一个 Agent 可管理多个事务并交付多个通道 |
| TransportChannel | 校验收发端点，表示一条已验证路径 | PeerConn 独占句柄，每条通道关联一个 SharedUdpSocket |
| SharedUdpSocket | 唯一底层接收、消费者路由、共享生命周期，调用 base 收发 | 独占一个 base::UdpSocket，可被多个候选/事务/通道引用 |

Agent 建立路径，PeerConn 管理已连接的对端，SharedUdpSocket 保持实际 Socket。同一 Socket 上的不同地址对可分别创建通道，每个地址对只允许一个已注册的通道。

### 3.3 谁持有通道与 Socket

应用持有 PeerConn。以下说明 Agent 向 PeerConn 移交通道时的所有权变化。

| 时点 | 持有与转移 |
|---|---|
| 路径确认期间 | 发布流程临时持有待交付通道；候选引用保活实际 Socket |
| 成功回调期间 | PeerConn 将 TraversalResult 中的 unique_ptr 移入当前实例的 channel_，向应用交付 ConnectionInfo |
| 成功回调之后 | PeerConn 独占通道，Agent 不参与逐包收发 |
| 通道关闭 | 释放本通道路由及强引用，不影响同 Socket 的其他通道 |
| 最后一个监听器/候选/通道退出 | 停止底层接收并关闭 Socket，等原生操作排空后析构 |
| Executor | 应用拥有，必须活到以上清理完成；引用计数不能代替事件循环继续运行 |

路由通过弱引用访问通道。关闭时，PeerConn 等待通道排空后释放通道并回到 Idle。共享监听器的关闭事件留到整体停止时统一等待。

## 4. 模块划分与核心类

### 4.1 模块总览

![模块划分与每个模块的核心类](figures/v3/02-modules-transport-channel.png)

上图为 M3 阶段的模块划分，当前模块及职责见下表。

| 模块 / 目录 | 核心类或组成 | 对外产物 / 职责 | 直接依赖 |
|---|---|---|---|
| p2p / p2p/peer_conn | PeerConn、ConnectionInfo | 面向绑定的远端建连、收发、取消和关闭 | agent |
| p2p_signalling / p2p/signalling | Signalling、PunchSignaling | 信令编解码、接收分发与请求关联 | core |
| p2p_agent / p2p/agent | Agent、TraversalTaskManager | 组装收集器、协商身份与角色、调度两条分支、裁决唯一终态 | direct、punch、nat、core、base |
| p2p_direct / p2p/direct | DirectConnector | 调度已授权的 LAN、公网和 IPv6 路径，不依赖具体打洞方法 | socket_pool、core、base |
| p2p_punch / p2p/punch | PunchPolicy、PunchConnector、PunchClient、PunchServer、PunchListener、PunchValidator | 打洞方向与调度、单次尝试、监听复用、路径验证 | signalling、nat、socket_pool、core、base |
| p2p_nat / p2p/nat | NatCollector、DetectNatType、ProbeNatBehavior、Analyze、NatCache | 后台维护网络快照、检测、样本分析及同 Socket 缓存 | stun、core、base |
| p2p_stun / p2p/stun | Bind、Encode、Decode、StunServer | Message、Reply、BindingError、ChangeRequest、StunServerSocketConfig | core、base |
| p2p_socket_pool / p2p/socket_pool | SocketPool | 管理 SocketId、候选容量、事务关联、补充和回收 | core、base |
| p2p_core / p2p/core | TransportChannel、SharedUdpSocket、PendingBudget | 公共 ID、路由、通道、必要暂存、共享生命周期 | base |
| p2p_portmap / p2p/portmap（可选） | PortMapper（规划） | 后续主动端口映射候选；具体协议实现待选 | core、base |
| base / base | Executor、EventLoop、base::coro、Timer、UdpSocket、DnsResolver、BufferPool、状态/地址/时间/日志 | 通用运行时与 IO；包含 NetworkMonitor 和安全随机源 | C++20、corral、系统库，可选 fmt |

### 4.2 依赖方向

**当前构建** 箭头从使用方指向它链接的目标。

```mermaid
flowchart LR
    PC["P2P::p2p"] --> A
    A --> D["P2P::direct"] --> SP
    P --> SIG["P2P::signalling"] --> CORE
    A["P2P::agent"] --> P["P2P::punch"]
    P --> SP["P2P::socket_pool"]
    SP --> CORE
    P --> NAT
    N[nat_detect] --> NAT["P2P::nat"]
    NAT --> STUN["P2P::stun"]
    S[stun_server] --> STUN
    STUN --> CORE["P2P::core"]
    CORE --> BASE["base::base 或 base"]
```

**目标依赖。** Agent 组装独立服务。TraversalTaskManager 持有事务，向 direct 和 punch 传入已授权的参数、剩余预算、停止通知与结果回调。执行层不依赖 agent 的 TraversalTask 定义，不能反向包含 Agent 头文件。DirectConnector 和打洞分支共用路径验证逻辑。详见[执行层架构](#punch-architecture)。

当前静态库的依赖顺序为 `P2P::nat → P2P::stun → P2P::core → base`。core 只提供共享收发与路由，STUN 模块负责注册和解析控制报文。`nat_detect` 链接 `P2P::nat`，`stun_server` 链接 `P2P::stun`。两者都可以独立运行。

应用链接 `P2P::p2p` 即可使用 PeerConn。需要自行接管通道的调用者仍可链接 `P2P::agent`。

### 4.3 类型与文件归属

| 类型或职责 | 源码位置 | 说明 |
|---|---|---|
| TransportChannel | [transport_channel.h](../p2p/core/transport_channel.h) | 静态工厂登记路径，返回独占句柄 |
| SharedUdpSocket | [shared_udp_socket.h](../p2p/core/shared_udp_socket.h) | 公开订阅和发送方法，底层 Socket 保持私有 |
| 分发与暂存 | [shared_udp_socket.cc](../p2p/core/shared_udp_socket.cc)、[transport_channel.cc](../p2p/core/transport_channel.cc) | `DispatchPackets` 分发，`Context` 持有早到包，`PendingBudget` 记录共享额度 |
| Binding 与服务端 | [stun.h](../p2p/stun/stun.h)、[stun_server.h](../p2p/stun/stun_server.h) | [codec.cc](../p2p/stun/codec.cc) 负责报文编解码，[codec_internal.h](../p2p/stun/codec_internal.h) 声明内部请求解析入口 |
| PeerId、TransactionId、SocketId、ChannelId、NetworkId | p2p/core/ids.h | P2P 语义的公共值类型 |
| NatInfo / StunInfo / Candidate | 分属 nat、stun、punch | 候选地址与打洞决策分开表示 |
| Agent / TraversalTaskManager | p2p/agent/agent.h/.cc、traversal_task_manager.h/.cc | 后者只跟踪 P2P 事务，不重做 base 任务调度 |
| Config / Callbacks / TraversalResult | [agent.h](../p2p/agent/agent.h) | 顶层业务 API |
| Status、StatusOr、地址、时间、日志、数据报与批量结果 | base 现有公共头文件 | 直接复用，不重定义 p2p 版本 |

## 5. 建立路径、交付与退出流程

### 5.1 正常接入顺序

![从 Connect 到成功回调再到业务传输的时序](figures/v3/04-success-sequence-transport-channel.png)

1. 应用启动 base::Executor，在其所属线程创建 Agent，安装回调，调用 Start。
2. 应用调用 Connect(peer, options)，得到本地事务 ID。管理器读取 NAT 快照，准备可用直连地址。
3. 应用经 send_traversal_message 发送协调消息，将已认证的远端消息交回 HandleTraversalMessage。双方授权后核对分类与打洞方向，分别调度直连和选定的打洞策略。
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
| Gathering | 取得当前快照或 Unknown，准备本地直连地址。专项 Socket 留到选定方法后准备 |
| Negotiating | 完成入站授权、地址交换、方法与角色核对 |
| Punching | 并行分支共享总期限，选定一条双向验证通过的路径或全部结束 |
| PathReady | 同一候选确认、Pending 路由准备完成，等待原子发布 |
| Succeeded | 通道已发布并交付，控制事务结束 |
| Failed / Cancelled | 清理未发布资源，报告唯一失败终态 |

取消与发布在控制线程串行裁决。取消先发生则撤销 Pending；发布先发生则通道已归业务，后续 Cancel 无权关闭。重复 Connect 的拒绝/合并策略在 P0 明确，不暗中创建相同地址路由。

### 5.3 早到包、确认重传与失败

**当前 M2 行为。** `Create` 注册路由后到第一次 `StartReceive` 之前，[Context::Deliver](../p2p/core/transport_channel.cc#L254-L288) 可以暂存命中路径的报文。尚未登记的路径没有通道队列。首次订阅按顺序交付并归还预算，关闭时归还剩余额度。主动暂停接收后不再暂存。

**M3 集成要求。** 发送首个探测前先注册控制消费者，响应 SelectPunchListener 前先登记观察者。候选确认期间准备路由，事务暂持通道，完成确认并赢得发布裁决后才把句柄交给业务。确认失败或取消时须注销未发布的路由并释放预算。

Confirm 发出前可按预算切换候选；发出后对端可能已经发布，本事务只能重试同一选择或失败。成功后保留有界、无 Agent 引用的确认响应记录，支持对端重传。网络丢包可能导致一端发布、另一端最终超时；业务握手超时负责关闭该类孤立通道，不能保证两端原子成功。

握手失败、长期网络断开和自动重连属于业务策略；库不因业务握手失败自动继续旧事务的候选探测。

### 5.4 关闭顺序

![应用退出顺序及最后引用关闭规则](figures/v3/08-shutdown.png)

`Agent::async_stop()` 先拒绝新事务，停止直连和主动调度，保留排空所需的信令分发。随后关闭服务端准入、撤销请求入口，等待应答、监听器、后台检测和信令等待者退出。停止完成后没有 Agent 回调。已交付通道继续独立收发，短期确认重放不保活 Agent。

TransportChannel::async_close 停止本通道新提交和交付，注销路由，等待已受理发送与正在执行的回调结束并释放暂存。只能使用 base 支持的独立取消，不能关闭共享句柄来取消单通道，不能保证已受理数据绝不会发出。

当前 [SharedUdpSocket](../p2p/core/shared_udp_socket.h) 在最后一个强引用释放时开始异步关闭。需要确认排空的调用方先保存 `closed_event()`，释放通道、订阅及其他持有者，再 `co_await *closed_event`。单条通道的 `async_close()` 只等待本通道排空。停止 Executor 前必须完成所有相关清理，回调中不能阻塞等待自身退出。

## 6. 数据面与第三方 base 的边界

### 6.1 直接复用现有 IO

![收发路径：同步借用、按需留存和 base 有界发送队列](figures/v3/06-data-path.png)

| 能力 | 使用的 base API / 类型 | P2P 必要工作 |
|---|---|---|
| 创建 Socket | UdpSocket::Open(executor, options)，随后 Bind(address) | 保存唯一所有者，校验候选；Bind 失败也先关闭已 Open 对象 |
| 接收 | `StartReceive(receive, error)` | 每个 SharedUdpSocket 只安装一份底层订阅，上层通过 `RegisterPacketHandler` 或通道路由接收 |
| 发送 | `SendBatch`、`async_send`、`async_send_batch` | 共享层公开三个入口，TransportChannel 公开批量发送并先校验路径 |
| 结果 | base::SendBatchResult / DatagramSendResult | 原样返回逐包 status、bytes、native_error，不建立另一套结果状态 |
| 地址/元数据 | base::SocketAddress、ReceivedDatagram、PacketInfo | 保留 scope、实际本地地址、TOS 和截断信息 |
| 队列/平台能力 | SocketOptions、SocketCapabilities、SocketFeature | 配置和查询，不重建发送调度器、缓冲池或 offload 实现 |
| 关闭 | Close+WaitClosed 或 async_close | 等待原生操作退出，之后才释放 Socket 与借用存储 |

所有上层收发都经过 SharedUdpSocket。共享层不提供 `async_receive`，避免与唯一接收入口竞争。协程发送借用 Socket，调用方从创建操作到完成或取消排空都要保持它存活。描述符至少保留至提交，负载保持有效且不可修改直到操作结束。

### 6.2 接收是否复制：按实际生命周期决定

| 场景 | 数据处理规则 |
|---|---|
| 回调内解析 STUN/Probe 或同步处理业务 | 直接借用 payload；解析出的值可独立保存 |
| 回调内同步转交下一个消费者 | 直接借用，不因经过 core 就复制 |
| 按通道分组 | 可整理 ReceivedDatagram 描述符后构造 ReceiveBatch，不等于复制 payload |
| Pending 或 core 确需延迟处理 | core 仅复制需要留存的包，限制单通道和服务总量 |
| 业务异步队列、跨线程、长期保存 | 业务在回调返回前保存到其自有存储，避免 core 先复制一遍 |
| 回调结束后仍要使用解析结果 | 保存解析后的值对象，例如 `Reply`。原始数据视图不能随协程挂起而延长寿命 |

base 回调视图在回调返回后失效；复制描述符或将其放入 shared_ptr 不保活底层字节。默认通道采用同步回调，不承诺返回拥有存储的异步接收批次。Shared IO 不为一个消费者暂停整个 Socket 来延长借用期限。

必要暂存可复用 base::BufferPool，但它要求池和分配的操作/归还在创建线程、池活得比分配长；不能当作跨线程共享租约。业务自有副本的预算与生命周期由业务管理，core 只管理自己的 Pending 等存储。有效副本可跨 Socket 关闭保存，借用视图不能。

### 6.3 唯一接收入口与路由

[SharedUdpSocket::DispatchPackets](../p2p/core/shared_udp_socket.cc#L190-L248) 对批次中的每份数据报独立处理。

1. 跳过负载或控制信息截断、缺少实际本地地址的报文。固定本包可见的注册范围，回调内新增的订阅从下一包开始参与。
2. 按优先级从高到低尝试处理器，同级按注册顺序。STUN 客户端和服务端使用 100，按地址对匹配的通道在优先级 0 参与。返回 `false` 继续匹配，`true` 终止当前包的分发。
3. 注册方保存 `Subscription`，Socket 保存弱引用。同步分发期间临时持有回调。接收错误会通知每个仍有效且提供错误回调的订阅。

P6 的 Probe 与确认重传需要通过同一入口注册，协议模块负责核对事务、来源、Token 和有效期。core 不解析上层协议。

同一 SharedUdpSocket 按具体本地端点和远端端点组成的地址对路由。重复注册同一地址对会失败，即使请求了不同的 ChannelId。上层协议在一条 TransportChannel 上复用业务流，例如由 QUIC 端点处理连接 ID 和流。对端地址改变时需要另行发现、验证和接入新路径。

base 允许通配地址绑定，但 P2P 复用依赖实际目的地址：缺少 receive_destination 能力时只使用具体地址绑定。每包必需元数据缺失、负载截断或控制元数据截断导致路径信息不可靠时，丢弃/计数或拒绝对应路由，不能把通配地址当成已观察到的目的地址。

### 6.4 发送、背压和平台优化

发送方提供 base::Datagram，base 受理时复制描述符，**payload 仍由发送方保活到最终完成**，包括取消排空期间。core 不强制复制或接管业务缓冲；生成控制报文的任务保存自己的内容。通道 async_send_batch 的描述符和 payload 必须在其异步操作实际使用期间有效。

回调式受理失败不再调用 completion；受理成功才交付一次最终结果。core 的路径校验拒绝遵循同一规则。base 负责内部 would-block、部分发送和优化回退；P2P 不因批次总错误重发整批，成功或无法确认未提交的包不盲目自动重试。协议重传按自身事务、幂等和期限执行。

`UdpSocket::Pump` 在发送和接收阶段共享本轮发送完成回调的预算。回调内追加的发送可能在该回调返回后、同一轮 Pump 内完成。SharedUdpSocket 应在提交前准备好发送上下文，在完成回调中释放相应存储，不能假设下一轮事件循环才会收到结果。预算和重试由 base 管理。

当前 [PendingBudget](../p2p/core/shared_udp_socket.h#L16-L34) 的 `channel_bytes`、`channel_packets`、`total_bytes`、`total_packets` 默认分别为 64 KiB、64 包、4 MiB、4096 包。共享同一预算对象的 Socket 共用总额和通道 ID 集合。M3 由 Agent 把以下配置映射到预算对象，`socket_options` 直接传给创建入口。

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

[Bind](../p2p/stun/stun.cc) 在同一 Socket 上先订阅再发送，每笔事务使用一个 96 位随机 ID。`ChangeRequest` 的 `None`、`Port`、`Ip`、`IpAndPort` 分别对应 0、2、4、6。普通请求省略换源属性，`Message::has_change` 可以区分显式零值和属性缺失。

| 接收或等待结果 | `Reply` 与重试行为 |
|---|---|
| 成功 | ID 匹配，来源为 `expected`，若有 `origin` 也必须一致，映射地址族须匹配。返回 `message` 和实际收包地址 `local` |
| 协议错误 | 匹配 ID 的错误可以来自 `target` 或 `expected`。保存 `error` 并终止重试 |
| 本地失败 | 参数、随机数或收发失败返回空结果，`timeout` 为假 |
| 响应窗口耗尽 | 同一 ID 最多发送三次。每次发送完成后默认等待 300、600、1200 ms，全部耗尽才置 `timeout` |

事务只用一个 `coro::Event` 记录接收完成状态。回调先保存结果，再调用 `ready.trigger()`。协程在发送完成后以及 `anyOf` 等待结束后检查 `ready.triggered()`，兼顾早到响应和超时重传。详见 [Binding 源码解析](analysis/002-stun_cn.md)。

[StunServer](../p2p/stun/stun_server.cc) 支持同一执行器上的一个或四个 UDP Socket。四个 Socket 按 A:p、A:q、B:p、B:q 排列。成功响应包含明文和 XOR 映射以及 `RESPONSE-ORIGIN`，四 Socket 模式额外返回 `OTHER-ADDRESS`。`advertised` 指定通告地址，部署方负责保证实际公网来源一致。

服务端对非法换源标志返回 400，对未知必选属性或单 Socket 收到的有效换源属性返回 420。换源响应无法提交时尝试从原 Socket 返回 500。指纹无效、超过请求上限或被限流时静默丢弃。支持 `SOFTWARE`、`FINGERPRINT`、统计与停止订阅。库默认关闭限流，独立程序默认全局每秒 1000、单 IP 每秒 50。当前支持 UDP Binding 和行为发现所需的部分扩展，未提供身份认证或 TURN。参见 [中文部署指南](stun_server_cn.md) 和 [英文部署指南](stun_server.md)。

StunInfo 保存 host 与 port（默认 3478），不是 NAT 检测结果。host 可为域名或 IP 字面量，不含协议前缀/端口；服务器端口不能为零。地址直接复用 base::IpAddress/SocketAddress，域名通过 base::DnsResolver 解析。P2P 在外部输入边界检查地址初始化、地址族、scope、端口和候选策略，不假定值类型构造器替业务完成这些检查。

#### 7.1.1 NAT 检测结果与接口

两个 `DetectNatType` 重载按第二个参数的类型区分。传入单个 `Address` 时，协程返回 `NatInfo`。传入 `std::vector<Address>` 时，协程返回 `NatDetectionResult`，即使向量里只有一个地址也会保留逐目标记录。

| 类型 | 范围 | 职责 |
|---|---|---|
| [NatDetectionResult](../p2p/nat/nat_detector.h#L59) | 一轮检测 | `nat_info` 保存汇总结论，`probe_results` 保存各主目标的探测结果。另记录有效目标数、不同回复来源数、本地端点和公网 IP 是否一致，以及额外 Socket 的补测信息 |
| [StunProbeResult](../p2p/nat/nat_detector.h#L39) | 一个去重后的 STUN 主目标 | `target` 标识目标，`initial_binding` 保留首次请求结果，`response_sources` 记录采信的回复端点，`nat_info` 保存该目标的行为与映射，`unstable_binding` 标记最终复核失败 |
| [NatInfo](../p2p/nat/nat_types.h#L106) | 单目标或整轮的 NAT 信息 | 通过 `nat_type()` 按当前字段计算分类。整轮类型从 `result.nat_info.nat_type()` 读取，逐目标信息从 `result.probe_results[i].nat_info` 读取。缓存只保存 `NatInfo` |

`ProbeNatBehavior` 按输入顺序为每个有效且不重复的目标创建一条 `StunProbeResult`。超时或复核失败的记录保留在 `probe_results` 中供诊断。汇总时只统计仍有映射的记录，`valid_target_count` 统计有效主目标，`distinct_source_count` 统计这些记录中去重后的回复端点。整轮 `nat_info.mapped` 取首个有效主目标的映射。

#### 7.1.2 行为分类与端口补测

| NatInfo 信息 | 用途 |
|---|---|
| MappingBehavior：Unknown / EndpointIndependent / AddressDependent / AddressPortDependent | 判断目标相关映射 |
| FilteringBehavior：Unknown / EndpointIndependent / AddressDependent / AddressPortDependent | 独立记录过滤行为 |
| `filtering_confidence` | 记录过滤观测的证据强度，与端口分配的 `allocation.confidence` 分开 |
| `local`、`mapped`、`destination_dependent` | 记录本地端点、公网映射及目的相关性。无法区分 ADM 与 APDM 时，仍可能确认映射随目标变化 |
| `allocation.kind`、`allocation.stride`、`allocation.confidence` | 记录端口分配模式、步长与置信度 |
| `network`、`detected_at` | 记录网络代次和检测开始时间，供缓存校验 |

主探测在同一 Socket 上先完成所有目标的过滤测试，再主动访问备用端点测试映射。多目标重载在确认目的相关、至少两个主目标有效且本地为 IPv4 时，尝试用第二个 Socket 补测端口方向。`extra_target` 和 `extra_binding` 单独保存最后一次尝试，补测可以修正 `nat_info.allocation`，不替换主映射，也不增加主目标或来源计数。补测只使用临时 Socket 做 Binding，保存关闭事件并等待其排空。详见 [NAT 检测源码解析](analysis/003-nat_detection_cn.md)。

只有换源超时才进入下一项过滤测试，协议错误不能当作 NAT 拦截。两次换源都超时后仍须复查原映射。证据不足时保留 Unknown。`NatCache::Lookup` 要求原 Socket 仍存活且对象相同、网络代次相同且非零、TTL 未到期。调用方负责提供最新网络代次。

[示例程序](../examples/nat_detect/main.cc) 默认按 3、2、2 个目标最多尝试三轮，共涉及五个不同服务。每轮使用新 Socket，保留先前端口避免立即复用。`SummarizeNatPath` 可按本地和公网 IP 筛选同一路径的样本。示例选择整轮结果，不跨端口拼接过滤证据。此策略属于工具层，单次库调用不自动执行三轮。

当前 `Analyze` 和 `ApplyExtra` 分析样本并给出端口趋势。P7 的 `PortPredictor` 将据此生成有预算限制的候选。

### 7.2 SocketPool 与探测入口

SocketPool 管理主动探测及专项任务所需的 Socket 数组、容量、SocketId 和关闭等待。PunchServer 独立持有可跨事务复用的 PunchListener。双 EasySym 响应方也可使用专项池。监听器不会随发起方的池一起清空。

池内发送经 `SocketPool::async_send`，监听器通过所持 `SharedUdpSocket::async_send` 应答。双方都先检查事务、目的地址和发包预算，禁止越过共享 IO 访问原生句柄。发送缓冲由等待完成的协程持有。

向整个候选池探测通过遍历各 Socket 分别提交，不能把多 Socket/多端口发送称为一个 GSO 批次。未选中候选释放事务规则后可复用或关闭；成功 Socket 仍由 SharedUdpSocket 持有，可能继续服务其他通道。

同一端口预测域的客户端和服务端共享异步流程互斥，覆盖完整采样与探测；串行 Post 不能避免协程交错污染端口分配。优先使用独立探测 Socket，无法隔离业务干扰时降低置信度或回退。

<a id="easytier-policy"></a>

### 7.3 从双方 NAT 类型选择打洞方法

**当前执行流程。** [DirectConnector::Gather](../p2p/direct/direct_connector.cc) 收集直连地址。[Negotiate](../p2p/agent/traversal_task_manager.cc) 交换 NAT 分类、直连地址和能力，确定打洞主动方。有效的 `remote_nat` 用于预估单向方法和诊断偏差，最终决策和结果采用本次协商的快照。普通打洞与直连并发验证。当前只执行普通打洞和直连。

#### 7.3.1 参考实现与模块边界

下表路径均相对 EasyTier 的 `easytier-core/src/connectivity/`，版本见第 10.4 节。

| EasyTier 源码与入口 | libp2p 目标行为 |
|---|---|
| `stun/collector.rs:235–293,373–400` · `get_stun_info` | `NatCollector` 首次读取时启动唯一后台任务，立即返回最近的快照 |
| `hole_punch/peer_adapters.rs:40–60` · `candidates` | EasyTier 读取路由中的 `stun_info`。应用可通过 `ConnectOptions.remote_nat` 提供同等提示，双方协商时核对 |
| `direct/mod.rs:322–475,623–789` | `DirectConnector` 独立尝试可直达的 LAN、公网及 IPv6 地址，允许必要的反向协调 |
| `hole_punch/udp/task.rs:27–81`、`connector.rs:398–451` | 管理器检查准入、活动事务及能力，再调用策略函数。应用的单次 Connect 取代组网层的后台 Peer 遍历 |
| `hole_punch/udp/common.rs:6–151` | `PunchPolicy` 集中处理 NAT 分类、方法和主动方。只计算，不持有 Socket，也不发信令 |
| `hole_punch/udp/binding.rs:135–204` | Agent 组装平级的 PunchConnector 和 PunchServer，二者共享收集器、信令、对称打洞互斥与结果交付入口 |
| `hole_punch/udp/connector.rs:228–359`、`client.rs` | PunchConnector 控制尝试顺序与退避，PunchClient 只执行一次具体方法 |
| `hole_punch/udp/server.rs:265–411,519–615`、`punch_listener.rs` | PunchServer 受理被动请求，跨事务管理 PunchListener 的准备、选择、复用和退役 |
| `hole_punch/udp/rpc.rs`、`socket_array.rs` | PunchSignaling 关联请求与响应，SocketPool 管理本地探测数组。外部信令传输和 base IO 沿用现有接口 |

<a id="punch-architecture"></a>

**目标对象关系。** 实线表示组装或持有，虚线表示调用、消息分派或返回验证结果。每个节点都能同时为一个 Peer 主动连接、为另一个 Peer 提供监听。

```mermaid
flowchart TD
    A["Agent"] --> N["NatCollector"]
    A --> T["TraversalTaskManager"]
    A --> D["DirectConnector"]
    A --> C["PunchConnector"]
    A --> S["PunchServer"]
    A --> G["PunchSignaling"]
    T --> X["TraversalTask · 每笔连接"]
    T -.-> N
    T -.-> P["PunchPolicy · 计算方法与角色"]
    T -.-> D
    T -.-> C
    C --> U["PunchClient"]
    U -.-> G
    G -.->|协商| T
    G -.->|授权后的操作| S
    S --> L["PunchListener · 可复用"]
    U --> Q["SocketPool · 探测数组"]
    U -.-> K["SymPunchLock"]
    S -.-> K
    D -.-> V["PunchValidator · 每条路径"]
    Q -.-> V
    L -.-> V
    V -.->|验证结果| X
    T -.->|唯一发布| H["TransportChannel"]
```

| 对象 | 负责的工作 | 生命周期与边界 |
|---|---|---|
| Agent | 组装服务，登记入口并控制启停 | 服务端就绪后开放主动连接。各组件的异步工作由可排空的运行期对象持有，不捕获裸 Agent 指针 |
| TraversalTaskManager | 准入、查重、事务合并、总期限、取消、选路与发布 | 持有活动事务。保留 Run 的最终裁决，具体监听器、批次和重试交给执行模块 |
| TraversalTask | 保存本地与线上 ID、Token、两类角色、终止事件、预算和待交付通道 | 每笔事务一份，独立定义于 [traversal_task.h](../p2p/agent/traversal_task.h)，负责候选对校验与最终确认 |
| [PunchContext](../p2p/punch/punch_context.h) | 向直连和打洞分支提供执行器、套接字池、信令、配置和任务回调 | 由 TraversalTaskManager::Execute 构造，跨重试复用。分支借用上下文，监听器不得缓存它或其中的回调 |
| PunchSignaling | 发送请求、挂起等待、关联回复、超时与去重，转发已认证的入站消息 | 不负责网络传输。应用继续提供 send_traversal_message 和 HandleTraversalMessage |
| PunchConnector / PunchClient | 前者根据已协商决策调度尝试，后者执行单次 C、S 或 E 并交回路径 | Connector 持有 Client。每次执行独立保存临时资源，禁止把某个 Peer 的重试状态放入共享成员 |
| PunchServer / PunchListener | 前者分派五类打洞操作并管理监听器，后者维护一个监听 Socket、映射与观测记录 | Server 在没有本地主动任务时也能响应。事务只借用已授权的监听资源 |
| PunchValidator | 校验实际来源、挑战与回显 | 每条路径独立。事务发起方负责 Confirm，管理器统一发布或回滚 |

代码按职责放入 `p2p/punch/punch_{policy,connector,client,server,listener,signaling,validator}.h/.cc`。沿用 `p2p/socket_pool`、`p2p/nat` 和 `p2p/core`。直连单独放入 `p2p/direct`。Rust 的运行环境与结果接入由现有 base、共享 Socket 和业务回调承接，无需为每个 trait 建一层 C++ 基类。

#### 7.3.2 后台 NAT 信息与实际映射

- `Agent::Start` 在配置了可用 IPv4 STUN 服务时首次读取收集器，触发后台检测。没有可用结果时立即返回 Unknown，连接流程不等待整轮检测。无 STUN 配置仍可直连。
- 对齐 Rust UDP 检测周期。普通成功或 Symmetric 补测完成后等待 600 秒。失败、Unknown 或 Symmetric 未完成补测时等待 10 秒。`DetectNat()` 请求提前刷新，同一轮中的重复请求合并。用 `base::Clock` 记录样本年龄，刷新周期与信息有效期分别判断。
- 本地快照按网络代次和源地址区分。网络变化立即使旧信息失效，丢弃旧轮次的迟到结果并触发刷新。远端提示超期、缺失或不适用于当前路径时按 Unknown 处理。成功更新后按变化通知 `on_nat_changed`。停机时取消定时等待、排空检测与临时套接字。
- 检测快照提供分类和分配趋势。实际监听地址由当前打洞 Socket 的 Binding 或有效端口映射产生。禁止把后台临时 Socket 的映射复制给新 Socket。网络变化后，未确认的旧路径必须重新验证或在原期限内结束。

#### 7.3.3 本端方法选择表

沿用 [NatType](../p2p/nat/nat_detector.h) 的值。Open 对应 OpenInternet，Cone 包含 NoPat、FullCone、Restricted、PortRestricted，EasySym 包含 SymmetricEasyInc/Dec 并保留方向，HardSym 包含 Symmetric 和 SymUdpFirewall。证据不足保留 Unknown。

以下表格给出**本端能否主动发起 UDP 打洞**。行是本端，列是对端。默认启用对称打洞，已合并 `collect_udp_punch_tasks` 对本地 Open 的提前退出。直连单独判断。

| 本端 / 对端 | Open | Cone | EasySym | HardSym | Unknown |
|---|---|---|---|---|---|
| Open | — | — | — | — | — |
| Cone | — | C | — | — | C |
| EasySym | — | S | E | — | S |
| HardSym | — | S | — | — | S |
| Unknown | C | C | — | — | C |

- **C** 为 `ConeToCone`，**S** 为 `SymToCone`，**E** 为 `EasySymToEasySym`。E 仅允许 PeerId 较小的一方主动。**—** 为 `None`，仍可响应对端请求或走直连。
- Rust 先处理对称打洞禁用开关，再判断远端 Unknown、本地 Unknown，最后判断 Open 和其他组合。因此 Unknown → Open 为 C，Open → Unknown 在任务收集时直接跳过。不得把表格对称化。
- 禁用对称打洞时，本端为 EasySym/HardSym 且对端也为对称类型时返回 None，对端为其他类型时返回 C，包含 Open 和 Unknown。其他行保持不变。双方协商时任一端禁用专项策略都按禁用处理。
- 策略计算与能力检查分开。双方取已实现且允许的方法交集。P7 前不执行 S，P8 前不执行 E。专项方法尚未实现或未启用时按禁用规则重新计算一次，再过滤不可用的方法。没有共同方法时仅保留直连。无可执行分支时立即报告不支持，避免等待一个不会启动的任务。

#### 7.3.4 单边 Connect 与打洞方向

`PunchPolicy` 对同一份双方快照分别计算 A→B 和 B→A。双方使用一致的 PeerId 字节序。一次事务中明确区分三项职责。

| 职责 | 决定方式 | 生命周期 |
|---|---|---|
| 事务发起方 | 单边 Connect 的调用方。双方同时发起时沿用 M3 的 PeerId 仲裁 | 持有胜出的协议事务 ID、Token、直连候选编号分配权和最终 Confirm 权。各端本地取消 ID 保持不变 |
| 打洞主动方 | 仅一方可主动时由该方执行。双方都可执行 C 时由事务发起方执行一次。双 EasySym 由 PeerId 较小方执行 | 按选定方法发起操作，分配打洞路径编号。反向执行不创建第二笔事务 |
| 打洞响应方 | 已获授权的另一方 | 准备监听资源并按请求应答，不能单独改变事务角色或选路 |

EasyTier 两端各自调度，C 允许两端主动。本库要交付唯一通道，因此在同一事务内合并重复尝试。双方都返回 None 时不派发 UDP 打洞。只有对端已确认承担主动角色时，本端才进入响应等待。更新后的 NAT 快照用于下一笔事务，当前事务不在重试中途换角色。

#### 7.3.5 直连、打洞与最终选路

1. `DirectConnector` 只使用应用已授权且仍有效的地址。地址就绪即可尝试，无须等待打洞分支，也不要求 Direct 超时才开启打洞。EasyTier 可跳过已直连 Peer，本库只合并同一事务内的分支，不能接管已交付给应用的通道。
2. `PunchConnector` 依据决策组织普通尝试和专项尝试，`PunchClient` 每次只执行一种方法。对端 `PunchServer` 独立服务已授权的操作。具体顺序见[策略执行](#punch-attempts)。
3. 各分支在事务内共享总期限、Socket 数量、速率和发包预算。独立保留验证状态。直连与打洞并发时，不能向子任务借出随后会因 vector 扩容或重排而失效的引用。注册后使用稳定存储和唯一 pair_id，控制包按事务、Token、pair_id 和实际 Socket 分发。
4. 事务发起方在已验证路径中选一条，同轮优先可用直连。首次预留后锁定 pair_id 与 nonce，禁止切换。取消其他主动探测后，仍须保留该路径的被动应答，直至完成确认或终止。发布前等待所有借用退出，按第 5 章交付或回滚。单个分支失败不终止仍可执行的另一分支。

[candidate.h](../p2p/core/candidate.h) 定义候选地址，[punch_types.h](../p2p/punch/punch_types.h) 定义策略类型，[messages.h](../p2p/signalling/messages.h) 定义信令消息。`CandidateType` 标识地址来源，[PunchPolicy](../p2p/punch/punch_policy.h) 根据双方的 `PunchCapabilities` 计算 `PunchDecision`，其中的 `PunchMethod` 表示计划尝试的打洞方法。[Agent](../p2p/agent/agent.h) 通过 `ConnectionMethod` 报告实际获胜路径。例如双方协商尝试 ConeToCone 后，直连仍可能先通过验证并最终获选。双方先完成 NegotiateTraversal，未保留旧版协商入口。

| 字段或类型 | 取值 | 谁使用 |
|---|---|---|
| `Candidate.type` → `CandidateType` | Host、ServerReflexive、Predicted | 描述地址来源。配对时检查地址族、授权与策略约束，不再要求双方来源相同 |
| `PunchDecision.method` → `PunchMethod` | None、ConeToCone、SymToCone、EasySymToEasySym | 记录目标方法，允许先尝试 C。另存主动方 PeerId，None 时留空 |
| `TraversalResult.connection_method` → `ConnectionMethod` | Direct、ConeToCone、SymToCone、EasySymToEasySym | 只上报实际交付的路径。即使选择了 S，直连胜出时仍报告 Direct |

候选对只在实际路径需要验证时保存地址、Socket 和验证状态。批次、等待事件与重试参数归单次尝试。第 8.2 节冻结的是目标方法、允许的前置尝试与角色。结果由胜出路径记录，不能从最终地址反推。

<a id="punch-attempts"></a>

#### 7.3.6 打洞执行顺序和失败处理

`try_cone_before_sym` 默认开启，双方协商允许 C 且仍有专项预算时生效。主动方沿用目标策略的角色。目标为 C 时只执行 C。目标为 S 或 E 时，先给 C 一段受限时间，未验证成功再进入对应专项协程。C 成功直接报告 ConeToCone。若 C 不能启动且专项仍可用，跳过 C。不能把所有时间都花在前置尝试上。禁用对称策略时先按第 7.3.3 节重新决策，不进入专项。

| 情况 | 处理方式 |
|---|---|
| 同一信令超时 | PunchSignaling 在剩余期限内重发同一请求。服务端合并进行中的重复请求，完成后重放结果，不重启批次 |
| 单次尝试无路径 | PunchClient 先撤销观测和订阅，排空本次借用。PunchConnector 检查剩余时间和预算，进入下一允许步骤或有界退避重试 |
| 对端 Busy | 等待可取消的退避，不推进预测轮次，不重置事务期限。到期或取消立即结束 |
| 明确拒绝、身份不符或目标未授权 | 拒绝对应请求，禁止通过切换策略绕过拒绝。事务授权被撤销时停止整个事务 |
| 已锁定路径 | 仅重传同一 Confirm，禁止从 C 切回 S/E。路径已获胜时取消其他主动任务并排空 |

`SymPunchLock` 由同一实例的客户端和服务端共享，覆盖同一预测域的完整采样与专项尝试。主动方可取消地等待，服务端无法立即获取时返回 Busy。进入退避、普通 C 或发布等待前释放互斥。跨事务长期重连与黑名单留给业务层。

#### 7.3.7 监听器复用与实际来源

PunchServer 持有监听记录。C、S 默认请求 `force_new=false`、`prefer_port_mapping=true`。先判断网络代次、地址族、映射有效性、授权和容量，再优先使用有效的主动端口映射。没有端口映射能力时允许有效的 STUN 映射。强制新建不得悄悄借用旧记录，容量不足返回 Busy。

| 状态 | 进入与退出条件 |
|---|---|
| Pending | 申请资源并登记收包处理。监听和映射就绪后转 Active，失败或停止转 Retiring。不得提前通告 |
| Active | 可供选择。按 Peer、事务、Token、尝试和实际 Socket 隔离观测记录，更新最近选择与活动时间 |
| Retiring | 停止接纳新事务，撤销过期观测，等待在途操作退出后释放服务端引用。现有业务通道保留独立引用 |

参考 Rust 的清理周期，每 5 秒检查一次。最近 40 秒有活动或最近 30 秒被选中时保留有效监听器。活动借用未退出前禁止销毁。网络变化、映射失效或停机时立即停止复用。定时器使用 base 时钟，测试可推进时间。

C 在返回监听地址前登记事务观察。信令声明地址和实际 UDP 来源分别记录。来源变化时先验证事务和目标授权，再交给 PunchValidator 核验。不同 IP 不得自动继承原有授权。取消一笔事务只释放其观测记录，不能注销同一监听器上其他事务或业务通道的路由。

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

发送回调不阻塞网络线程。异步发送时保存或移动消息，并复制需要留存的 Peer ID。外部负责序列化、传输、对端认证，库检查方向、状态、事务、候选范围及有效期。外部发送失败时调用 `NotifySendFailure(message.transaction_id)`，不能仅凭回调返回推断送达。

### 8.2 穿透协调消息

TraversalMessage 包含 transaction_id、request_id、128-bit session_token、type、kind（Request/Response）、local_peer、remote_peer 和 variant payload。transaction_id 关联整个穿透，request_id 区分多次调用。响应回显事务、请求和操作，反转发送/接收方；校验 type/kind/payload 一致。

<a id="traversal-negotiation"></a>

#### 8.2.1 单边连接的协调流程（目标）

EasyTier 通过路由获取对端信息，并分别调度直连和打洞。本库由业务选择对端，在原有五个 EasyTier 同名操作之外增加一次 `NegotiateTraversal` 请求和响应，用来取得相同的决策输入。**只维护一套未发布协议**。双方使用相同的字段定义，功能开关只控制本次允许执行的策略。

1. A 调用 `Connect(B)`，建立本地事务和总期限。A 通过已认证信令发送本地 NAT 分类、有效性、允许的方法、直连地址与对应的 pair_id。直连用非零奇数编号，打洞主动方按实际需要分配非零偶数编号，两者分别递增且不回收。远端提示供预选，最终按本次双方交换的快照计算。无需发送原始 STUN 样本或本地 SocketId。
2. B 校验身份、方向、事务、Token 和请求范围。把 `on_incoming` 的授权输入改为协商摘要，授权通过后才创建入站任务、准备监听或发包。已授权的请求重传复用原回答，不重复调用应用。B 回复本端分类、开关、匹配的直连候选、目标方法、是否允许前置 C 和主动 PeerId。缺失信息显式填 Unknown。双方在各自本地检查实际目标地址。
3. A 使用请求和回复重新计算决策。双方冻结本次输入，拒绝角色、方法或关联字段不一致的结果。双方同时 Connect 时，先以 PeerId 解决事务冲突，再计算打洞方向。仅事务合并可以重选线上 ID 和 Token。反向打洞只改变打洞角色。
4. 允许直连的双方按协商地址开始验证。C、S 需要选择监听器，E 直接发起双端协同请求。每次尝试通过已认证请求关联方法和路径编号，只允许已协商的顺序。如反向请求早于协商回复到达，接收方暂不分配资源，主动方在总期限内重试同一请求。协商响应丢失时重发协商请求，响应缓存必须覆盖本次期限。
5. 请求按发送方和事务分配独立 request_id，按 Peer、事务、方向、操作、请求号和 Token 关联响应。同一请求重发保持负载不变。pair_id 单独关联 UDP 路径，不能用请求号推算。迟到请求不得重建已结束的任务。协商超时受 Connect 的总期限约束。

以 A 为 Cone、B 为支持单对称策略的 EasySym 为例。只有 A 调用 Connect，B 负责发起打洞，A 保留最终选路权。图中省略并行直连、可选前置 C 和未命中后的补充尝试。

```mermaid
sequenceDiagram
    participant A as A · Cone
    participant B as B · EasySym
    A->>B: NegotiateTraversal 请求
    B->>B: 授权并计算双方方向
    B-->>A: SymToCone，B 主动
    B->>A: SelectPunchListener
    A-->>B: 已授权监听地址与事务关联
    B->>A: SendPunchPacketEasySym
    A-->>B: 本轮操作完成
    A->>B: Probe 与 Ack
    B->>A: Probe 与 Ack
    A->>B: Confirm，锁定唯一候选
    B-->>A: ConfirmAck
```

#### 8.2.2 对应 EasyTier 的五类操作（目标）

当前 [TraversalMessage](../p2p/signalling/messages.h) 通过 `NegotiateTraversal` 交换直连候选和能力。`SelectPunchListener` 只携带打洞候选编号、新建要求和端口映射偏好。当前使用 STUN 获取监听器映射。

| 操作 | 请求对端执行的动作及主要参数 | 成功响应 |
|---|---|---|
| `SelectPunchListener` | 选择监听 Socket，携带本次尝试的 pair_id、`force_new`、`prefer_port_mapping` | 返回实际监听映射、pair_id 和事务关联 |
| `SendPunchPacketCone` | 从选定监听 Socket 向已授权的 `dest_addr` 发包，携带每批包数、批次数和间隔 | 本轮操作执行结束后返回空成功或明确错误 |
| `SendPunchPacketEasySym` | 向对方公网 IP 的预测端口范围发包；携带 `listener_mapped_addr`、`public_ips`、`base_port_num`、`max_port_num`、`is_incremental` | 本轮操作执行结束后返回空成功或明确错误 |
| `SendPunchPacketHardSym` | 按有界端口探测算法发包；携带 `listener_mapped_addr`、`public_ips`、`port_index`、`round` | `next_port_index`，供下一轮继续探测 |
| `SendPunchPacketBothEasySym` | 为双可预测对称 NAT 准备候选池并安排发包；携带 `udp_socket_count`、`public_ip`、`dst_port_num`、`wait_time_ms` | `is_busy`、可选的 `base_mapped_addr` |

SendPunchPacketHardSym 用于单对称场景，不承诺双 Hard Symmetric 可打通。max_port_num 等字段保留参考实现的数量语义，不能直接误当最大端口号。所有包数、端口范围、Socket 数和期限仍受本地预算约束。任一操作返回成功只代表请求完成/接受，不代表 UDP 路径成功。

重复请求不重复启动发包；可重发有界缓存响应。取消/超时后迟到结果不能推进状态。Cancel 是本地取消，对端已接受的请求按自身预算结束，不假定存在远端立即取消消息。

监听器的目标和批次必须匹配本次授权及资源上限。响应方只有在首次有效请求到达时才启动发送。打洞角色变化不改变原有身份认证和授权范围。

<a id="punch-sequences"></a>

#### 8.2.3 三种方法的独立时序

图中 Client 和 Server 分属不同 Peer，表示本次打洞方向。RPC 响应表明对应操作已完成或准备就绪。双向验证、Confirm 和最终交付沿用第 8.3 节，由事务角色决定。控制协议的关联字段使用本库定义。

**C · ConeToCone**（Rust `client.rs:52–158`、`server.rs:772–832`）。监听请求失败时不为本次 C 额外绑定本地 Socket。反向发包与本地验证并行，不能等远端整个批次结束才开始收包。

```mermaid
sequenceDiagram
    participant C as PunchClient
    participant S as PunchServer
    participant L as PunchListener
    C->>S: SelectPunchListener
    S->>L: 选择或新建，登记观测
    S-->>C: 实际监听映射与事务关联
    C->>C: 绑定实际 Socket，取得映射并注册接收
    C->>L: 首个 UDP 探测
    par 请求反向发送
        C->>S: SendPunchPacketCone
        S->>L: 执行已授权的有界批次
        S-->>C: 操作完成或失败
    and 验证路径
        L-->>C: 反向探测与应答
        C->>C: 核对实际来源和挑战
    end
```

**S · SymToCone**（Rust `client.rs:341–440`）。对称侧主动。下图从可选的 C 前置尝试结束后开始。优先尝试直接连接监听地址，可预测分支未命中时，只有授权、配置和剩余预算都允许才继续下一轮。

```mermaid
sequenceDiagram
    participant C as 对称侧 PunchClient
    participant S as 锥形侧 PunchServer
    C->>C: 获取共享互斥，准备 SocketPool
    C->>S: SelectPunchListener
    S-->>C: 监听映射
    C->>C: 检查直达路径和本轮有效样本
    opt 尚未命中且分配趋势可用
        C->>S: SendPunchPacketEasySym
        S-->>C: 操作完成或 Busy
    end
    opt 尚未命中且允许有界补充尝试
        C->>S: SendPunchPacketHardSym
        S-->>C: 下一轮位置或 Busy
    end
    C->>C: 保留命中 Socket，排空其余尝试并释放互斥
```

**E · EasySymToEasySym**（Rust `client.rs:470–568`）。PeerId 较小方主动。E 专项直接使用 `SendPunchPacketBothEasySym`，无需 `SelectPunchListener`。如果日志里先出现监听请求，应归属于独立的 C 前置尝试。

```mermaid
sequenceDiagram
    participant C as 较小 PeerId
    participant S as 较大 PeerId
    C->>C: 获取互斥，准备候选池并取得本轮映射
    C->>S: SendPunchPacketBothEasySym
    alt 响应方忙
        S-->>C: Busy
        C->>C: 清理本轮资源，释放互斥后退避
    else 双方就绪
        S-->>C: 基础映射与协同窗口
        C->>S: 在授权窗口内协同验证
        S-->>C: 返回实际路径的探测与应答
    end
```

S 和 E 的候选池先按事务与本轮授权关联观测。实际命中后再将具体 Socket、实际来源与路径编号绑定并执行双向挑战。普通分支与专项分支不能沿用彼此的验证记录。

### 8.3 UDP 双向验证与候选确认

![Probe 固定头与事务关联字段](figures/09-probe-header.png)

固定头共 42 字节（不含 UDP/IP Header）：Magic 4、Version/Type 各 1、Flags 2、Length 2、Transaction ID 16、Session Token 16；按网络字节序序列化，不直接发送 C++ struct。Length 表示完整控制报文长度。第一版定义以下固定头之后的负载，全部整数为网络字节序，解析器须按类型检查精确长度：

| Type | 负载 | 处理规则 |
|---|---|---|
| Probe | pair_id（8 字节）+ challenge（16 字节） | pair_id 按第 8.2.1 节分方向分配，不复用；challenge 为每次路径验证生成的随机值 |
| Ack | pair_id（8）+ echo_challenge（16） | 从实际收到 Probe 的本地 Socket 返回原挑战；只接受本端仍在等待的挑战及匹配来源 |
| Confirm | pair_id（8）+ selection_nonce（16） | 事务发起方在本地双向验证完成后提出路径，响应方也检查自己的验证结果；同一事务只接受一个选择 |
| ConfirmAck | pair_id（8）+ echo_selection_nonce（16） | 响应方验证本地双向探测完成、准备 Pending 路由后应答，再发布本地通道；事务发起方匹配应答后发布 |

各类型均为 66 字节，Magic 为 `P2P3`，版本为 1，Flags 为零，Probe、Ack、Confirm、ConfirmAck 分别为 1～4，不能根据 C++ enum 内存布局生成。事务与 Token 在已认证的穿透消息关联信息中建立：事务发起方生成 Token，响应方回显并绑定授权 Peer，重复请求不得更换 Token。这不增加第 8.2 节的操作种类，但属于本文相对 EasyTier 的消息封装扩展；每个请求/响应的公共字段 `session_token` 包含该关联信息。

每条路径两端都发送自身挑战并验证回显；仅收到对方 Probe 不代表双向验证完成。已授权的 pair_id 与实际 Socket/地址组合绑定，响应方只针对收到它的候选应答。Confirm 重传使用同一 nonce，ConfirmAck 必须幂等；成功后保留与事务重试期限一致的有界响应记录。确认超时后只能在原预算内重试或失败，迟到消息不得重新发布已取消事务。有限丢包网络无法保证两端同时宣告成功；一端已发布、另一端最终超时的情况由业务握手超时关闭处理，不能宣称实现分布式原子提交。此协议是新的设计，不与 EasyTier 原版 UDP 协议互通。

安全随机数使用系统能力，例如 Windows BCryptGenRandom、Linux getrandom 等；不依赖 SSL 库。随机 Token 不是密码学身份认证，也不保护对抗在途攻击；外部必须提供经过认证的信令及真正的业务握手。可选的报文验证回调可调用外部已有安全能力，核心自身不实现密码学算法。未授权来源不应触发大流量回复；限制候选、通道、包速率、重试和资源上限。STUN MVP 仅支持无需认证的 Binding Discovery；MESSAGE-INTEGRITY 等能力可由外部扩展接口提供。

[handshake.cc](../p2p/core/handshake.cc) 负责 UDP 握手报文编解码和挑战校验，[messages.h](../p2p/signalling/messages.h) 定义信令负载。当前方法和执行范围见 [三种打洞算法与多轮尝试](analysis/009-punch_algorithms_cn.md)。

## 9. 公开控制 API、运行时与工程接入

应用层接口以 [peer_conn.h](../p2p/peer_conn.h) 为准，完整调用顺序见 [PeerConn 示例](../examples/peer_conn/main.cc)。下文保留底层控制 API 的说明。

### 9.1 Agent 控制入口

以下为 [Agent](../p2p/agent/agent.h) 的公开接口摘录。所有操作和回调都在所属执行器上串行执行。

```cpp
class Agent final {
 public:
  static std::unique_ptr<Agent> Create(Config, base::Executor&);
  ~Agent();
  Agent(const Agent&) = delete;
  // Install callbacks before Start. Startup validates configuration without
  // binding a permanent socket.
  void SetCallbacks(Callbacks);
  base::Status Start();
  // Diagnostic only. Traversal obtains a fresh mapping on each candidate
  // socket.
  base::Status DetectNat();
  NatInfo GetNatInfo() const;
  // Each accepted local ID receives exactly one success or failure callback.
  base::StatusOr<TransactionId> Connect(PeerId, const ConnectOptions& = {});
  // Use the peer identity from the authenticated transport. Input is deferred
  // to prevent reentrancy.
  void HandleTraversalMessage(PeerId authenticated_peer, TraversalMessage);
  // Cancel by local ID. Published channels cannot be revoked through this API.
  void Cancel(TransactionId);
  // Report the wire ID from the failed message. Simultaneous open may change
  // it.
  void NotifySendFailure(TransactionId);
  Statistics GetStatistics() const;
  // Drain tasks, diagnostics and unpublished sockets before destruction. No
  // callbacks follow completion.
  base::coro::Task<void> async_stop();
};
```

启动前安装 `send_traversal_message`、`allow_candidate`、`on_traversal_succeeded` 和 `on_failed`。接收入站请求还需 `on_incoming` 授权。`on_state_changed` 和 `on_nat_changed` 可选。`Config` 指定本机身份、具体 IP、STUN、Direct/Cone/IPv6 开关、并发数与预算。`ConnectOptions` 提供本地通道 ID 和有时限的远端提示。

目标版本由 Start 触发首次快照读取，DetectNat 请求刷新，GetNatInfo 立即读取当前快照。配置分别控制直连、IPv6、普通打洞及对称打洞，策略不得绕过显式禁用。on_incoming 接收第 8.2 节的协商摘要。停止时一并排空收集器。

TransportChannel::Create 可直接传入 ChannelId。省略或传入零时由 IO 服务分配非零 ID。服务内 ID 重复或同一 Socket 的地址对冲突时拒绝创建。查询与状态快照在所属线程完成，外部经 Executor 进入，业务回调不可阻塞。

### 9.2 第三方 base 基线

[cmake/base.cmake](../cmake/base.cmake) 固定 base 提交 `cc62d53160c9054bf2d10074717e14a2291625e2`。该版本的 `cmake/corral.cmake` 固定 corral 提交 `e9ece78359266efa79fb83a4947cf648f4779fb8`。父工程提供已有目标时以实际引入的版本为准。

| 当前已有 | P2P 接入方式 |
|---|---|
| base::Executor / EventLoop | 一个 P2P IO 服务使用一个执行线程；Start() 工作线程，Run(callback) 当前线程 |
| base::coro / corral | 结构化任务和取消；Spawn(function,args...) 提交根任务，有值任务在内部等待 |
| Timer / 时间 | `base::Clock::Get()->Now()` 产生 `base::Timestamp`，配置期限、提示有效期和打洞耗时均用 `base::TimeDelta` |
| UDP / DNS | base/network 下现有 API，资源与回调在所属线程关闭排空 |
| 状态/地址/日志 | Status/StatusOr、IpAddress/SocketAddress、时间、logging 直接复用 |
| 发送队列与优化 | 直接复用，不因移入 P2P 而重复实现 |

#### 调度与时间语义

`EventLoop` 通过 `TaskProcessor` 组合 `TaskScheduler`、`DelayedTaskScheduler` 和 `TimerScheduler`。即时任务单独排队，一次性延迟任务与可复用定时器按同一个截止时间堆排序。P2P 使用以下公开入口，调度器由 base 持有。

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

子任务使用 `base::coro::RunTaskGroup` 管理，回调借用 `base::coro::TaskGroup&`，通过 `Spawn` 启动任务。正常返回会等待所有子任务，持续重试的任务需在结束条件满足时显式调用 `Cancel()`。取消也作用于组内主协程，因此必须先撤销引用任务组的回调。等待组退出后，调用方才能释放子任务借用的资源。父工程自行提供 base 时也需提供上述接口。

<a id="coroutine-execution"></a>

#### 9.2.2 执行层的协程约定

**凡是需要等待的业务流程，优先写成可直接 `co_await` 的 `base::coro::Task<T>`。** 串行步骤直接等待返回结果。只有真正并发的分支才创建子任务。协程帧保存重试次数、截止时间和发送缓冲，避免为每一步增加回调、状态枚举和跨函数共享成员。

| 范围 | 执行约定 |
|---|---|
| Agent 与服务 | Start 和 Connect 同步校验并受理。长期收集、监听清理与每笔连接由有明确所有者的根协程驱动，`async_stop()` 等待退出 |
| PunchSignaling | 请求协程先登记等待者再发送，用 `anyOf` 等回复、取消和绝对期限。同步回复也不会丢失。先写结果再唤醒，所有退出路径撤销登记 |
| PunchConnector / PunchClient | 调度协程依次等待单次尝试、回退或退避。探测与反向信令使用同一尝试的任务组。操作完成与路径验证分别结算 |
| PunchServer / PunchListener | 准入与查表同步完成。创建监听器、映射查询、批次发送、到期清理和停止全部异步等待，服务端任务组不能借用已退出的事务组 |
| DirectConnector 与事务 | 直连和主动打洞在事务的 RunTaskGroup 内运行。首个分支失败不能取消仍可行的分支。保留独立的应答任务组直至确认结束 |
| 纯计算与同步收包 | PunchPolicy、编解码、匹配、授权判断和 PunchValidator 保持同步。收包回调立即解析借用的数据并返回消费结果，只把回复所需的小字段按值交给任务组 |

**取消与排空顺序。** 先停止接纳和撤销会产生新任务的订阅，再通知挂起等待者、取消子任务、等待任务组退出，最后释放资源。正常完成、超时、错误和取消共用可等待的清理路径。定时重试使用 Executor 的 WaitFor/WaitUntil，绝对期限来自 base::Clock。禁止阻塞执行器、脱离所有者的后台协程、直接使用第三方协程接口，以及跨挂起点保存借用的数据报视图。

| 文件 | 写法 | 项目示例 |
|---|---|---|
| 头文件 | 使用完整名称，如 `base::coro::Task<T>`、`base::coro::Event`。不在头文件中声明 `coro` 别名，避免影响包含方 | [SharedUdpSocket](../p2p/core/shared_udp_socket.h) |
| 使用协程的 `.cc` 文件 | 在文件内声明 `namespace coro = base::coro;`，统一写作 `coro::Task<T>`、`coro::Event`、`coro::allOf`、`coro::anyOf` | [NAT 并发采样](../p2p/nat/nat_detector.cc)、[STUN 超时等待](../p2p/stun/stun.cc) |

### 9.3 当前 base 提供的通用扩展

| 模块 | 当前契约 | P2P 使用位置 |
|---|---|---|
| base/network/network_monitor.h/.cc | 接口/地址/路由快照及变化订阅；拥有型快照、通知合并、generation；关闭后等待通知/回调排空 | 调用方使用快照代次检查 NatCache，Agent/punch 决定重试 |
| base/random.h/.cc | `Status FillSecureRandom(std::span<std::byte>)`，仅完整填充才成功，失败时丢弃全部输出 | 已用于 `GenerateTransactionId` 和 STUN 的 96 位事务 ID，以及 M3 的 Token、挑战和 nonce |

两项均为本地扩展。`FillSecureRandom` 同步调用系统随机源，无需 Executor。系统库由 base 声明，事务 ID、Token 格式及失败后的业务决策归 P2P。平台限制和验证范围见 [M1 记录](m1_implementation.md)。

`GetNetworkSnapshot()` 同步枚举本机接口、地址和可见路由，返回的 `generation` 为 0。`NetworkMonitor::snapshot()` 读取已启动监控器的缓存。监控快照通过 `NetworkId{snapshot.generation}` 标识网络，首代为 1，网络变化和采样失败后的恢复都会推进代次。采样失败期间缓存查询返回 `Unavailable`。两次采样之间的短暂变化可能遗漏，路由可读性由 IPv4、IPv6 两个标记分别表示。 仅在同一监控器实例内比较代次。采样失败时使用零值禁用缓存复用，更换监控器时清空缓存。

`NetworkMonitor::Core` 的模式从 `kIdle` 进入 `kCallback` 或 `kCoroutine`，启动失败保留 `kIdle`，关闭后进入 `kClosed`。`Start(callback)` 在所属线程同步交付初始快照。两种模式共用采样 Timer，协程模式另用已创建的通知 Timer 交付结果，保证停止接纳任务后仍能完成关闭。`WaitClosed` 等当前交付退出，允许回调中释放监控器。

快照类型统一使用 `base::NetworkSnapshot`。`BASE_ENABLE_COROUTINES=ON` 时，NetworkMonitor 另外提供 `async_wait_change()` 和 `async_close()`：首次等待启动采样并交付初始快照，后续等待消费变化或错误；无等待者时只保留最新结果。协程模式与 `Start(callback)` 互斥，同一对象只允许一个未完成的变化等待。取消等待解除登记但保留采样；关闭使未完成的等待返回 Cancelled，`async_close()` 等交付排空后才结束，允许在 finally 中清理。关闭协程开关时不暴露这些 API，回调模式仍可独立使用。

### 9.4 源码构建与目录

| 目录 / target | 内容 |
|---|---|
| 父工程提供的 base 或 FetchContent 获取的 base | 复用 `base::base` 或 `base`，独立配置默认下载到构建目录的 `_deps/base` |
| `P2P::core` | 公共类型、共享 Socket、传输通道 |
| `P2P::stun` | 协议编解码、Binding 客户端和服务端 |
| `P2P::nat` | NAT 行为检测、汇总和缓存 |
| [p2p.h](../p2p.h) | 聚合 Agent、通道、NAT、STUN、ID 和错误类型 |
| [tests](../tests/CMakeLists.txt)、[examples](../examples/CMakeLists.txt) | 公开头文件编译、回归测试、网络示例、`stun_server` 和 `nat_detect` |
| `P2P::p2p` | [PeerConn 示例](../examples/peer_conn/main.cc) 和 [多对端回归测试](../tests/peer_conn.cc) |
| `P2P::socket_pool`、`P2P::punch`、`P2P::agent` | [双端示例](../examples/p2p_punch/main.cc) 和 [集成测试](../tests/m3.cc) |

协程构建通过上游 CMake 在构建目录应用 MSVC 或 Clang 兼容处理，再生成包含协程帧缓存的 `corral-frames` 头文件。固定提交的 corral 源码保持原样。

应用通过 `add_subdirectory(libp2p)` 引入源码。libp2p 优先复用父工程中启用协程的 `base::base` 或 `base`，缺失时通过 [base.cmake](../cmake/base.cmake) 拉取固定版本。独立 base 支持协程 ON/OFF。

```powershell
# Build and test M3 from the repository root
cmake -S . -B build -DBASE_ENABLE_COROUTINES=ON -DBUILD_TESTING=ON -DP2P_BUILD_EXAMPLES=ON
cmake --build build --config RelWithDebInfo --parallel 6
ctest --test-dir build -C RelWithDebInfo --output-on-failure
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
| 对象生命周期 | Agent 可先停；通道/监听器/候选保活 SharedUdpSocket；最后引用排空 Socket |
| 模块边界 | core 提供公共机制，agent 顶层组装，算法向 core 注册消费者 |
| 图示 | PNG 展示原有模块边界，目标策略和反向打洞时序以第 7、8 章的 Mermaid 图为准 |

### 10.2 必须验证的契约

| 验证组 | 必须覆盖 |
|---|---|
| 成功交付 | 仅在双向验证、同一路径确认和发布后交付非空通道；一次终态；业务可以立即订阅/发送 |
| 取消与发布 | 竞争串行裁决；发布后取消不撤销通道；迟到响应不复活已结束事务 |
| 所有权 | Agent Stop 后业务继续收发；同 Socket 多通道相互隔离；最后引用触发实际排空，无引用环 |
| 接收与复制 | 同步路径不复制 payload；Pending/业务异步按需保存；视图不逃逸，不重复复制 |
| base 发送契约 | 受理拒绝无回调、接受后一次完成；部分成功不整批重发；payload 活到最终完成 |
| 路由与授权 | STUN/Probe/业务最多交付一次，拒绝错误来源、无效 Token 和重复地址对，通配及元数据限制有效 |
| 背压与公平性 | base ResourceExhausted 透传；Pending 单通道/总量有界；混合负载实测，不假定控制优先 |
| 路径协议 | 单向可达不能成功；Confirm 丢失可幂等重试；发出后不切换候选；角色冲突处理正确 |
| NAT 与策略 | Mapping/Filtering、分配步长、样本过期、网络切换、Cone/Sym 组合和预算内失败 |
| 控制消息 | 一次前置协商与五类打洞操作，覆盖反向请求早到、角色冲突、去重、错误、超时和取消 |
| 基础扩展 | 随机源失败不降级；网络监控一致快照、重复通知、关闭竞争和失败路径 |
| 源码接入 | base 协程 ON/OFF、P2P 依赖检查、公开头文件、源码接入；四平台分别报告覆盖 |

真实网络覆盖家庭、企业、移动、CGNAT 和 IPv6；记录检测/打洞耗时、成功率样本与分布、Socket 峰值、丢包、内存和 CPU。性能基准对照普通/批量/offload、大小包、多通道/多 Socket，报告复制次数、PPS、吞吐和 P99 延迟，不能用分层图或上游报告推导性能。

### 10.3 实现与待验证事项

| 项目 | 当前结论 | 阶段 |
|---|---|---|
| Agent 接口、配置和授权 | 见第 9.1 节。受理时返回本地 ID，终态异步交付 | P6 已实现 |
| Probe 编码与验证 | 第 8 章固定格式，测试覆盖错误 Token、单向可达和确认丢包 | P6 已实现 |
| Agent 与通道独立退出 | 见 [双端示例](../examples/p2p_punch/main.cc)。执行器持续运行至 Socket 排空 | P6 回环通过 |
| 跨主机连接 | 验证实际 NAT 映射、双栈回退和外部信令延迟 | P6 待补验 |
| base 源码接入与 NetworkMonitor 平台覆盖 | base 独立、不引用 P2P，数据生命周期不变 | P1/P3 |
| FIFO 混合流量是否需要通用优先级扩展 | 首版不在 core 新建发送运行时 | P4/P10 |

实施顺序保持 P0～P10。P6 内新增 [M3.7～M3.14](libp2p_implementation_plan.md#easytier-alignment)，完成后进入 P7。

### 10.4 参考与历史边界

- [base 依赖声明](../cmake/base.cmake)、[M1 扩展清单](m1_extensions.md)、[构建说明](../README_cn.md)。
- EasyTier 用于检测、候选池与穿透策略机制参考；本次核对的本地提交为 `0d9c52b169dc2112687ddefcf571cd01d383193c`。五类操作名称保留对应关系，本项目外部封装和 Probe 确认协议仍为独立设计。
- rquic、MsQuic、QUICHE 仅作 datapath 与生命周期参考，不是链接依赖，不按其 API 重做 base。
- 旧 M1、Asio/Timer 报告、base_tmp 和旧配图保留为历史，本版只以正文引用的图片与契约为准。第三方代码实际复用前核对许可证及固定版本。

M2 的本地回环结果只覆盖共享 IO、STUN 与检测模型。实际穿透成功率、平台性能和 Agent 生命周期仍需按后续阶段分别验证。
