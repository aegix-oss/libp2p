# 001 SharedUdpSocket 源码与原理分析

上篇 [000 打洞原理](000-stun_and_udp_hole_punching_cn.md) · [源码学习目录](README.md) · 下篇 [002 STUN Binding](002-stun_cn.md)

> **本篇先看什么**　先读第 1～4 节和第 6 节，跟一份 STUN 回复从收包入口走到订阅回调。通道暂存、发送队列和性能基准可以第二遍再看。

同一个 UDP 端口上，STUN 事务 A、B 正在等同一台服务器的响应，业务通道 C 正在接收另一个对端的数据。假设 B 的响应先到，下一份就是业务包。为什么响应不会交给 A，业务包又不会被 STUN 截走？

**底层 Socket 只启动一次接收，分发器逐包选择接收者。** 通用处理器检查报文内容，业务通道匹配本地和对端地址。谁先返回 `true`，谁就结束这份包的分发。

| 阅读目的 | 建议从这里开始 |
|---|---|
| 先看两份包分别去了哪里 | [1. 一次收包](#receive) |
| 跟踪 Socket 怎么建立 | [2. 打开、绑定与接收](#open) |
| 分清回调由谁持有 | [3. 对象关系](#objects) · [4. STUN 订阅](#stun) · [5. 通道路由](#route) |
| 理解优先级和两次查表 | [6. 逐包分发](#dispatch) |
| 排查业务包没有到达应用 | [7. 交付、暂存与丢弃](#delivery) |
| 判断何时能释放资源 | [8. 发送](#send) · [9. 关闭](#close) |
| 查日志、复现测试或定位函数 | [10. 验证与排查](#verify) · [附录 A. 源码索引](#source) · [附录 B. 性能记录](#perf) |

文中代码按函数或类节选，`...` 表示省略的实现。示意代码会单独注明。

<a id="receive"></a>

## 1. 同一批次里的两份包分别去了哪里？

假设本地绑定 `0.0.0.0:5000`，A、B、C 按顺序注册。它们共享同一个 `base::UdpSocket`、本地端口和发送队列。A 和 B 的优先级都是 100，C 的优先级是 0。

```mermaid
flowchart LR
    U["base::UdpSocket"] -->|StartReceive| D["DispatchPackets"]
    D --> A{"STUN A · 100"}
    A -->|false| B{"STUN B · 100"}
    B -->|false| C{"DispatchChannel · 0"}
    A -->|true| E["停止分发当前包"]
    B -->|true| E
    C -->|true| E
    C -->|false| F["无匹配，丢弃"]
```

图中每次判断只针对当前数据报。看同一批次中连续到达的两份包。

| 到达的包 | 事务 A | 事务 B | 业务通道 C |
|---|---|---|---|
| B 的响应 | 来源符合，但事务 ID 不同，返回 false | 匹配并唤醒 B，返回 true | 不调用 |
| 来自另一个业务对端的数据 | 来源不同，返回 false | 若仍有效则返回 false，否则跳过 | 端点匹配，进入通道处理 |

即使 B 在第一份包的回调中结束，第二份包也会从头开始判断。分发时会跳过已经失效的订阅。若 C 已经注册，但应用还没开始接收，C 可以先把业务包放入自己的队列。

### 1.1 从打开端口到交付业务包

```text
Open → Bind → StartReceive → 返回共享 Socket
    ├── 注册 STUN 事务 → RegisterPacketHandler → 通用处理器列表
    ├── 创建业务通道 → TransportChannel::Create → SharedUdpSocket::RegisterChannel → 登记地址对
    ├── 收到数据 → DispatchPackets → 按优先级处理，必要时调用 DispatchChannel
    ├── 收到错误 → DispatchError → 合并两类订阅，按顺序通知
    └── 最后一个持有者释放 → 析构 → Close → WaitClosed 回调 → 触发关闭事件
```

### 1.2 两个 StartReceive 分别启动什么？

底层的 `StartReceive` 让 Socket 开始收包，通道的 `StartReceive` 让应用开始接收已经分给它的包。中间还有两种注册操作，它们决定谁有资格看到数据报。

| 操作 | 作用范围 | 执行时机 |
|---|---|---|
| `base::UdpSocket::StartReceive` | 整个底层 Socket | `Open` 内安装一次批量收包和错误回调 |
| `SharedUdpSocket::RegisterPacketHandler` | 一项通用订阅 | STUN 事务和服务端按需注册 |
| `SharedUdpSocket::RegisterChannel` | 一个业务通道的路由 | `TransportChannel::Create` 调用它将地址对和处理器注册记录写入 `channels_by_pair_` |
| `TransportChannel::StartReceive` | 一个业务通道 | 上层准备好接收业务数据时安装回调，并交付该通道的早到包 |

接下来按这个顺序跟踪 A、B、C。先从底层开始，看看 Socket 如何取得分发需要的本地目的地址。

<a id="open"></a>

## 2. Open 如何建立唯一的接收入口？

从 `Open` 的入口沿主路径往下读，可以看到底层所有权在第 ③ 步发生转移。

```text
① 检查 budget ──为空──► 返回 InvalidArgument
    ↓
② 创建包装对象 s → base::UdpSocket::Open ──失败──► 返回底层错误
    ↓
③ s->socket_ 接管底层对象
    ↓
④ Bind(addr) → LocalAddress() → 保存到 local_
    ↓
⑤ 若为通配绑定，检查 receive_destination
    ↓
⑥ StartReceive(数据回调, 错误回调)
    ↓
⑦ 返回 s，之后可以注册多个处理器

④～⑥ 任一步失败 → 返回错误 → 局部 s 释放 → 析构发起异步关闭
```

### 2.1 从调用方看输入和返回值

[`main.cc:134–139`](../../examples/nat_detect/main.cc#L134)

```cpp
coro::Task<void> Run(base::Executor& e,
                     std::vector<std::string>& names,
                     int& code) {
  // ...
  // 使用 IPv4 通配地址，端口 0 让系统自动分配本地端口。
  // 第三个参数 {} 使用默认 SocketOptions。最后一个参数创建共享预算，
  // 同一服务若再打开其他 Socket，应传入同一份预算以统一统计缓存和通道 ID。
  auto io = SharedUdpSocket::Open(e, {base::IpAddress::Any4(), 0}, {},
                                  std::make_shared<PendingBudget>());
  // Open 已经在失败位置记录错误，示例退出时不重复打印。
  if (!io.ok()) {
    // io 是 StatusOr，失败时不能解引用。示例没有可继续探测的 Socket，
    // 因此请求停止执行器，再退出当前协程。
    e.Stop();
    co_return;
  }
  // ...
}
```

`e` 决定 I/O 回调在哪个 Executor 上运行。第三个参数 `{}` 使用默认 `base::SocketOptions`。示例只给主探测 Socket 创建一份预算。若需要一组 Socket 共享用量，应在调用前创建预算，再把同一个指针分别传给每次 `Open`。

### 2.2 先创建包装对象，再打开并绑定底层 Socket

[`shared_udp_socket.cc:55–86`](../../p2p/core/shared_udp_socket.cc#L55)

```cpp
base::StatusOr<SharedUdpSocket::Ptr> SharedUdpSocket::Open(
    base::Executor& e,
    base::SocketAddress addr,
    const base::SocketOptions& opts,
    std::shared_ptr<PendingBudget> budget) {
  // 缺少共享状态时立即失败，此时尚未申请底层 Socket。
  // 后续分配通道 ID 和缓存早到包都要解引用 budget，不能等到收包才检查。
  if (!budget) {
    LOGE("SharedUdpSocket::Open rejected: missing service budget");
    return base::InvalidArgumentError("missing service budget");
  }
  // 先建立包装对象的强引用，稍后才能向接收回调传递弱引用。
  Ptr s(new SharedUdpSocket(e, std::move(budget)));
  // 这里只打开底层 UDP Socket，地址绑定在下一步进行。
  auto udp = base::UdpSocket::Open(e, opts);
  if (!udp.ok()) {
    // 直接返回底层错误。此时 s->socket_ 仍为空，析构时无需发起关闭。
    LOGE("SharedUdpSocket open failed: {}", udp.status().ToString());
    return udp.status();
  }
  // 将底层对象的唯一所有权移入包装对象，后续失败由析构路径收尾。
  s->socket_ = std::move(*udp);
  // 绑定调用方指定的地址，端口 0 在此时由系统分配。
  auto status = s->socket_->Bind(addr);
  if (!status.ok()) {
    // 与 Open 失败不同，此时已持有底层对象。返回后 s 析构并启动异步关闭。
    LOGE("SharedUdpSocket bind failed: local={}, error={}", addr.ToString(),
         status.ToString());
    return status;
  }
  // 向系统查询绑定结果，不能直接把传入的 addr 当成实际地址。
  auto local = s->socket_->LocalAddress();
  if (!local.ok()) {
    LOGE("SharedUdpSocket local address query failed: {}",
         local.status().ToString());
    return local.status();
  }
  // 缓存实际绑定结果，后续 local() 直接返回此值。
  // 例如 0.0.0.0:0 可能变成 0.0.0.0:5000，端口已确定，IP 仍为通配地址。
  s->local_ = *local;
  // ...
}
```

这里有两种不同的指针。`Ptr s` 允许多个模块共同使用包装对象。`s->socket_` 则独占底层对象，保证所有模块经过同一个接收入口。即使后面某一步失败，也只有一个所有者负责发起底层关闭。

### 2.3 通配绑定为什么依赖目的地址元数据？

[`shared_udp_socket.cc:88–95`](../../p2p/core/shared_udp_socket.cc#L88)

```cpp
base::StatusOr<SharedUdpSocket::Ptr> SharedUdpSocket::Open(
    base::Executor& e,
    base::SocketAddress addr,
    const base::SocketOptions& opts,
    std::shared_ptr<PendingBudget> budget) {
  // ...
  // IPv4 和 IPv6 的通配绑定都可能从多个本地 IP 接收数据。
  // 例如两个包都发往端口 5000，来源也相同，只有实际目的 IP 不同。
  // 若只看 local_ 中的通配地址，这两份包将得到相同的路由键。
  if ((addr.host() == base::IpAddress::Any4() ||
       addr.host() == base::IpAddress::Any6()) &&
      // 若底层不能提供每份包的目的地址，后续无法可靠区分本地路径。
      !s->socket_->capabilities().receive_destination) {
    // 绑定已经成功，但接收能力不足。在安装接收回调之前就让 Open 失败。
    LOGE("SharedUdpSocket cannot receive destination metadata for {}",
         s->local_.ToString());
    return base::FailedPreconditionError(
        "wildcard requires packet destination");
  }
  // ...
}
```

例如机器上同时有 Wi-Fi 和有线网卡。两个包可以来自相同的对端，目的端口也相同，只有目的 IP 不同。

| 数据报 | `local()` 返回的绑定地址 | `d.info.local_address` | `d.peer` |
|---|---|---|---|
| 第一份 | `0.0.0.0:5000` | `192.168.1.10:5000` | `203.0.113.8:42000` |
| 第二份 | `0.0.0.0:5000` | `10.0.0.20:5000` | `203.0.113.8:42000` |

如果只看 `local()` 和 `peer`，两份包无法区分。业务通道需要具体的本地目的地址才能匹配路径，STUN 事务也要记录响应实际到达了哪个本地端点。这里检查底层能否提供目的地址。收包时，`DispatchPackets` 还会逐包检查这项信息是否存在。

### 2.4 绑定成功后，安装数据和错误回调

绑定成功后，`Open` 的最后一步是给底层安装两个回调。注册成功后，即使还没有任何业务处理器，底层接收入口也已经建立。

[`shared_udp_socket.cc:98–119`](../../p2p/core/shared_udp_socket.cc#L98)

```cpp
base::StatusOr<SharedUdpSocket::Ptr> SharedUdpSocket::Open(
    base::Executor& e,
    base::SocketAddress addr,
    const base::SocketOptions& opts,
    std::shared_ptr<PendingBudget> budget) {
  // ...
  // 底层回调只保留弱引用，避免与包装对象形成强引用环。
  std::weak_ptr<SharedUdpSocket> weak = s;
  // 只向底层订阅一次。此后增加 STUN 事务或业务通道都复用这两个入口。
  status = s->socket_->StartReceive(
      [weak](base::ReceiveBatch b) {
        // 临时强引用保证包装对象在整个批次的回调期间有效。
        // 若最后一个持有者已经释放，lock() 返回空，直接忽略迟到的通知。
        if (auto p = weak.lock()) {
          p->DispatchPackets(b);
        }
      },
      [weak](base::Status err) {
        // 接收错误属于整个 Socket，没有可用来筛选某条通道的数据报。
        if (auto p = weak.lock()) {
          // 底层错误需要同时通知通用处理器和业务通道。
          p->DispatchError(err);
        }
      });
  // 启动失败时返回状态，局部对象析构负责关闭。
  if (!status.ok()) {
    LOGE("SharedUdpSocket start receive failed: local={}, error={}",
         s->local_.ToString(), status.ToString());
    return status;
  }
  LOGI("SharedUdpSocket receiving: local={}", s->local_.ToString());
  // 只有两个回调都已安装才交给调用方，拿到 s 后无需再次 StartReceive。
  return s;
}
```

从底层接收入口向下看，数据和错误走两条不同的路径。两条路径都先尝试取得包装对象的临时强引用。

```text
base::UdpSocket::StartReceive（只安装一次）
    ├── 收到 ReceiveBatch
    │   └── weak.lock() 成功 → DispatchPackets(batch)
    │                          └── 每份包独立匹配，遇到 true 停止
    └── 收到 Status 错误
        └── weak.lock() 成功 → 取得处理器列表快照
                               └── 逐个通知仍有效的 error_handler

两条路径中，weak.lock() 失败都会直接返回。
```

### 2.5 回调为什么只捕获弱引用？

如果使用 `[s]`，包装对象拥有底层 Socket，底层 Socket 保存接收回调，接收回调又强持有包装对象。外部释放所有引用后，这个环仍能维持自身，导致析构无法开始。

```text
SharedUdpSocket ──独占──► base::UdpSocket ──保存──► 接收回调
       ▲                                            │
       └────────────── weak_ptr，不增加强引用计数 ────┘
```

`weak.lock()` 成功时，本次回调获得临时强引用。若处理器在分发过程中释放了外部最后一个句柄，`p` 仍会保护当前批次。若包装对象已经开始析构，后续回调无法再提升弱引用，就会直接返回。

### 2.6 Open 失败后谁负责清理？

| 失败点 | 返回给调用方的结果 | 内部资源如何处理 |
|---|---|---|
| `budget` 为空 | `InvalidArgument` | 尚未创建包装对象 |
| 底层 `UdpSocket::Open` 失败 | 原始错误状态 | 包装对象没有接管底层 Socket，析构直接返回 |
| `Bind` 或 `LocalAddress` 失败 | 原始错误状态 | 局部变量 `s` 离开作用域，进入异步关闭流程 |
| 通配绑定缺少目的地址能力 | `FailedPrecondition` | 同样由析构函数发起关闭 |
| `StartReceive` 失败 | 底层接收启动错误 | 不向调用方交付一个无法收包的 Socket，内部发起关闭 |

后几种路径中，`Open` 返回错误时，底层异步清理可能还在进行。调用方没有拿到成功对象，也就无法通过它获取 `closed_event()`。阅读错误路径时要区分函数返回错误和底层释放完成这两个时间点。

成功路径走到这里，Socket 已经能收到数据，但 A、B、C 还没有注册。此时到达的包找不到处理器，会被丢弃。要看一份包怎样找到接收者，先看 Socket 保存了哪些注册信息。

<a id="objects"></a>

## 3. 两个容器如何找到同一种回调？

STUN 需要逐个检查响应，通道可以直接按地址对查找。因此 `SharedUdpSocket` 分别维护有序列表和地址表。两者保存的都是 `PacketHandlerRegistration`，它决定执行顺序，并通过弱引用找到实际的 `PacketHandlerCallbacks`。

### 3.1 图 1　从 Socket 找到 A、B、C

假设两笔 STUN 事务 A、B 和业务通道 C 依次注册。A、B、C 是图中的标记，`order` 是 Socket 分配的注册序号。每条记录的 `callbacks` 都是弱引用，沿着向下的箭头就能找到对应的回调对象。

```text
SharedUdpSocket
│
├── packet_handlers_  →  shared_ptr<PacketHandlerList>
│   │                    PacketHandlerList = vector<PacketHandlerRegistration>
│   │
│   ├── [0]  →  PacketHandlerRegistration A  (priority=100, order=0)
│   │           └── callbacks (weak_ptr)
│   │                    │
│   │                    ▼
│   │               PacketHandlerCallbacks A  ← STUN 事务 A 的 Subscription 持有
│   │               ├── handler
│   │               └── error_handler
│   │
│   └── [1]  →  PacketHandlerRegistration B  (priority=100, order=1)
│               └── callbacks (weak_ptr)
│                        │
│                        ▼
│                   PacketHandlerCallbacks B  ← STUN 事务 B 的 Subscription 持有
│                   ├── handler
│                   └── error_handler
│
└── channels_by_pair_  →  unordered_map<AddressPair, PacketHandlerRegistration>
    └── (local, peer)  →  PacketHandlerRegistration C  (priority=0, order=2)
                          └── callbacks (weak_ptr)
                                   │
                                   ▼
                              PacketHandlerCallbacks C
                              │   (TransportChannel::Context::packet_callbacks)
                              ├── handler
                              └── error_handler
```

A 和 B 的优先级都是 100，A 的注册序号更小，所以先由 A 检查响应。只有 A 未认领时，才轮到 B。两者都未认领时，Socket 才按本地端点和远端端点查找优先级为 0 的通道 C。**三条注册记录共用一套序号，通用列表中只有 A、B，地址表中只有 C。**

### 3.2 注册记录与回调对象各存什么？

`PacketHandlerRegistration` 决定何时执行，`PacketHandlerCallbacks` 决定执行什么。Socket 直接比较注册记录中的 `priority` 和 `order` 就能确定顺序，排序时无需锁定或复制回调。

[`shared_udp_socket.h:119–128`](../../p2p/core/shared_udp_socket.h#L119)

```cpp
class SharedUdpSocket : public std::enable_shared_from_this<SharedUdpSocket> {
  // ...
 private:
  // 通用列表和地址表都按值保存这份记录。记录负责排序和定位回调，
  // 真正的函数对象由订阅句柄或通道 Context 保活。
  struct PacketHandlerRegistration {
    // 优先级决定先检查哪类处理器，业务通道固定为 0。
    int priority;
    // 两类处理器共用递增序号，保证同级顺序并排除收包时新建的订阅。
    uint64_t order;
    // 弱引用不延长回调寿命，执行前须先尝试 lock()。
    std::weak_ptr<const PacketHandlerCallbacks> callbacks;
  };
  // 通用处理器使用有序数组，收包时按优先级依次检查。
  // 通道 C 只在 channels_by_pair_ 中，因此遍历这个 vector 时不会遇到 C。
  using PacketHandlerList = std::vector<PacketHandlerRegistration>;
  // ...
};
```

**调用方只需要保存订阅句柄。** [公开的 Subscription](../../p2p/core/shared_udp_socket.h#L50) 持有一个[私有的 PacketHandlerCallbacks](../../p2p/core/shared_udp_socket.h#L111) 对象。返回句柄时，`shared_ptr` 转换为 `shared_ptr<const void>`，底层对象和控制块都保持不变。调用方可以复制或释放句柄，无法通过它直接调用 `handler` 或 `error_handler`。

```cpp
class SharedUdpSocket : public std::enable_shared_from_this<SharedUdpSocket> {
 public:
  // ...
  // 公开接口只提供生命周期管理。复制句柄会延长订阅寿命，
  // 调用方可用 reset() 释放自己的引用，不能通过 -> 直接执行回调。
  using Subscription = std::shared_ptr<const void>;
  // ...

 private:
  // ...
  // 注册记录保留指向这个具体类型的弱引用，分发时 lock() 后即可调用。
  // 通用订阅单独分配这个对象，业务通道把它放在 Context 内部。
  struct PacketHandlerCallbacks {
    // 同步检查一份借用的数据报。true 结束本包分发，false 允许继续尝试。
    PacketHandler handler;
    // 可选。底层接收失败时被调用，返回值不会影响其他订阅的错误通知。
    ReceiveErrorHandler error_handler;
  };
  // ...
};
```

[两个回调类型](../../p2p/core/shared_udp_socket.h#L44) 分别是 `bool(const base::ReceivedDatagram&)` 和 `void(base::Status)`。注册记录内部保留 `weak_ptr<const PacketHandlerCallbacks>`，分发时通过 `lock()` 取得带类型的强引用，无需从公开句柄转换回来。调用方须提供可调用的数据回调，只有错误回调可以省略。

下面把图 1 中的 A 和 C 分别展开。**比较右侧紫色实线的终点**，就能看出谁在维持回调对象的生命周期。

### 3.3 图 2A　STUN 事务直接持有回调对象

![STUN 事务 A 的 subscription 强引用独立的回调对象，通用列表通过 callbacks 弱引用同一个对象](figures/stun_subscription.svg)

[Bind 协程](../../p2p/stun/stun.cc#L43) 将返回的 `Subscription` 保存在局部变量 `subscription` 中。第 3.2 节的类型声明说明了为什么这个变量能保活回调对象。

协程等待响应和重试期间，`subscription` 一直有效。数据回调把匹配的结果写入 `result->reply`。接收出错时，错误回调保留默认结果。两者都通过 `result->ready` 唤醒协程。最后一个强引用释放后，Socket 列表里即使还保留注册记录，也无法再锁定该对象。

### 3.4 图 2B　业务通道把回调放在 Context 里

![通道 C 的 context_ 强引用整个 Context，地址表通过 callbacks 弱引用其中的 packet_callbacks 成员](figures/channel_context.svg)

[TransportChannel](../../p2p/core/transport_channel.h#L134) 的 `context_` 指向紫色外框。绿色框是内嵌成员 `packet_callbacks`。图中只展开与收包相关的成员。

`Context::packet_callbacks` 接收 Socket 分发的数据和错误，`Context::callbacks` 保存应用后来通过 `StartReceive` 设置的回调。应用暂停接收时只清空后者，所以 Socket 仍然能找到通道 C。

接下来分别看这两条注册路径。先看 A 和 B 怎样进入同一个列表，再看 C 怎样在地址表中建立路由。

<a id="stun"></a>

## 4. STUN 事务如何注册和释放订阅？

A 和 B 的响应可能来自同一端点，地址不足以区分它们。每笔事务都在发送前调用 `RegisterPacketHandler`，把预期来源和自己的事务 ID 保存在回调中。

### 4.1 Bind 先订阅，再发送请求

[`stun.cc:43–76`](../../p2p/stun/stun.cc#L43-L76)

```cpp
coro::Task<Reply> Bind(SharedUdpSocket::Ptr io,
                       Address target,
                       ChangeRequest change,
                       Address expected,
                       int ms) {
  // ...
  // 协程挂起等待响应时，局部句柄仍然存活。重传沿用同一订阅和事务 ID。
  auto subscription = io->RegisterPacketHandler(
      // 控制报文处理器使用优先级 100，先于优先级 0 的业务通道。
      100,
      // 按值保存预期来源和本次请求的 ID。两个回调共享 result 来唤醒同一协程。
      [result, target, expected, id = req.id](auto& d) {
        // 换源请求的错误响应也可能从原目标返回。
        if (result->ready.triggered() ||
            (d.peer != expected && d.peer != target)) {
          // 来源不符只表示本事务不认领，后续事务仍有机会检查这一份包。
          return false;
        }
        // 来源相同仍可能属于其他事务，需要继续解码。
        auto m = Decode(d.payload);
        if (!m || m->id != id) {
          return false;
        }
        if (m->type == MessageType::BindingError) {
          result->reply.error = std::move(m->error);
        } else {
          // 只有来自预期端点的成功响应才能提供映射证据。
          if (m->type != MessageType::BindingSuccess || d.peer != expected ||
              (m->origin && m->origin != expected) ||
              m->mapped->host().family() != expected.host().family()) {
            return false;
          }
          result->reply = {std::move(m), *d.info.local_address};
        }
        result->ready.trigger();
        // 事务已认领此包，后面的处理器不再收到它。
        return true;
      },
      // 底层接收错误也会唤醒事务，但以失败结束。
      [result](auto) {
        if (result->ready.triggered()) {
          return;
        }
        result->ready.trigger();
      });
  // ...
}
```

同一个事务[最多尝试发送三次](../../p2p/stun/stun.cc#L79)，复用编码结果、事务 ID 和同一份订阅。等待间隔依次为 `ms`、`2 × ms`、`4 × ms`。较早一次发送的迟到响应仍能匹配此事务。协程结束时局部 `subscription` 被释放。相比之下，[StunServer](../../p2p/stun/stun_server.cc#L235) 把处理请求的订阅放在成员容器里，持续接收后续请求。

### 4.2 B 的响应为什么能越过 A？

单独跟踪第一份响应。假设两个事务的来源校验都能通过，图中用 A、B 简写完整的事务 ID。

```text
收到 STUN 响应，事务 ID 为 B
    ↓
DispatchPackets → 事务 A (100) → 来源匹配，ID 不符 → false
                     ↓
                  事务 B (100) → 来源和 ID 都匹配
                     ↓
                  保存 reply → 触发 ready → true
                     ↓
                  本包分发结束，业务通道 C 不会收到它
```

A 返回 `false` 后，分发器才能继续尝试 B。这个先后次序在注册时就已确定。

### 4.3 RegisterPacketHandler 如何插入有序列表？

[`shared_udp_socket.cc:124–152`](../../p2p/core/shared_udp_socket.cc#L124)

```cpp
SharedUdpSocket::Subscription SharedUdpSocket::RegisterPacketHandler(
    int priority,
    PacketHandler handler,
    ReceiveErrorHandler error_handler) {
  // 将两个回调交给订阅句柄持有。
  auto callbacks = std::make_shared<PacketHandlerCallbacks>(
      PacketHandlerCallbacks{std::move(handler), std::move(error_handler)});
  // 当旧列表正在被遍历时创建副本，保证当前包的快照不变。
  // Socket 自己占一个强引用。若还有分发中的 snapshot，原地插入可能
  // 导致 vector 扩容，正在使用的迭代器也会失效。
  if (packet_handlers_.use_count() > 1) {
    auto next = std::make_shared<PacketHandlerList>();
    // 为现有项和新增项预留空间，避免复制时多次扩容。
    next->reserve(packet_handlers_->size() + 1);
    // 只复制有效的弱引用和排序信息。
    std::copy_if(packet_handlers_->begin(), packet_handlers_->end(),
                 std::back_inserter(*next),
                 [](const auto& r) { return !r.callbacks.expired(); });
    // 后续注册和下一份包从新列表开始，当前包继续沿旧列表前进。
    packet_handlers_ = std::move(next);
  } else {
    // 没有活动快照时直接清除过期项，复用已有容量。
    std::erase_if(*packet_handlers_,
                  [](const auto& r) { return r.callbacks.expired(); });
  }
  auto& handlers = *packet_handlers_;
  // 按优先级降序找插入位置，跳过所有同级项。
  // 例如已有 [100, 100, 0]，再注册 100 时插在 0 前面，保留同级注册顺序。
  auto pos =
      std::upper_bound(handlers.begin(), handlers.end(), priority,
                       [](int p, const auto& r) { return p > r.priority; });
  // 写入与通道共享的注册序号，返回值负责维持订阅。
  handlers.insert(pos, PacketHandlerRegistration{priority, next_order_++, callbacks});
  // 返回时转换为 shared_ptr<const void>，共享同一控制块。
  // 列表里只存弱引用，调用方必须保存返回值才能让回调继续生效。
  return callbacks;
}
```

```text
RegisterPacketHandler → 创建 callbacks
    ├── 已有分发快照 → 预留空间 → 复制仍有效的注册记录
    └── 列表可独占   → 原地清理过期注册记录
                         ↓
        upper_bound 找到首个更低优先级的位置
                         ↓
        插入 PacketHandlerRegistration → 返回 Subscription
```

### 4.4 为什么相同优先级能保持注册顺序？

单独看一个插入示例。假设通用处理器列表依次是 A(100)、B(50)、C(0)。比较器 `p > r.priority` 按降序查找，`upper_bound` 找到排在全部同级项之后的插入点。D(50) 会跳过 B(50)，插到 C(0) 前面。查找位置只需对数次比较，但清理失效项和移动数组元素仍可能需要线性时间。

把两种优先级放在一起比较，注意 D 与 B 的相对位置。

```text
原列表          A(100) ──► B(50) ──► C(0)
注册 D(80) 后   A(100) ──► D(80) ──► B(50) ──► C(0)
注册 D(50) 后   A(100) ──► B(50) ──► D(50) ──► C(0)
```

后两行各自从原列表开始，分别表示插到首个低优先级项之前、排在已有同级项之后。

### 4.5 释放订阅会立即移除列表元素吗？

```cpp
// 示意函数，演示复制和释放订阅句柄。
void ExampleSubscription(SharedUdpSocket::Ptr io,
                         SharedUdpSocket::PacketHandler handler) {
  // 仅这一步向列表插入一条记录，省略的错误回调默认为空。
  auto subscription = io->RegisterPacketHandler(100, handler);

  // 两个句柄指向同一个回调对象，处理器只会被注册一次。
  auto copy = subscription;
  // copy 仍然持有对象，下一份包到来时注册记录的弱引用仍能锁定。
  subscription.reset();

  // 释放最后一个外部句柄。若该回调正在执行，临时强引用仍会保护它。
  copy.reset();
}
```

如果调用方没有保存返回的 `Subscription`，临时句柄会在语句结束时销毁。列表只有弱引用，之后收包时就无法再取得这个处理器。若回调强持有保存句柄的对象，还要留意循环引用。

| 时刻 | `PacketHandlerRegistration` | `PacketHandlerCallbacks` |
|---|---|---|
| 事务等待响应 | 列表保存事务 A 的注册记录 | `subscription` 强持有回调对象 |
| Socket 正在执行回调 | `registration.callbacks.lock()` 已成功 | 分发函数也持有临时强引用，此时释放 `subscription` 不会中断当前回调 |
| 最后一个强引用释放后 | 注册记录可能还在，`lock()` 返回空，分发跳过它 | 回调对象已销毁 |
| 下次注册或满足清理条件的收包结束时 | 从当前列表移除过期注册记录 | 无需再次释放回调对象 |

释放句柄不会主动扫描数组。若注册时正有分发快照，复制的是注册信息及弱引用，回调对象仍然共享。最后一个强引用消失后，旧快照中的弱引用同样会失效。注册时会清理过期项。收包时若遇到过期项，在遍历结束且没有外层快照使用同一列表的情况下，也会顺手清理，避免 STUN 事务结束后每份业务包都重复扫描旧注册记录。

**快照固定的是候选项及其顺序，执行到每个候选项时仍要检查它是否存活。** 这个区别直接决定了回调内部增删订阅时下一步发生什么。

事务 A 结束后，Socket 可以继续服务 B 和 C。C 的退出方式有所不同，因为它的处理器内嵌在通道上下文里，Socket 还要维护一条地址路由。

<a id="route"></a>

## 5. 业务通道如何按地址对注册？

通道使用的 `Address` 别名统一定义在 [core/address.h](../../p2p/core/address.h)。从穿透流程进入时，[Prepare](../../p2p/agent/traversal_task.cc#L304-L325) 将实际绑定的本地地址和已验证的对端地址传给 `TransportChannel::Create`。这一步在交付前发生，早到包的处理见 [011](011-traversal_lifecycle_cn.md)。

### 5.1 一个地址对只对应一条通道

**在一个 `SharedUdpSocket` 上，一对具体的本地端点和远端端点最多注册一个 `TransportChannel`。** 假设本地端点是 `192.168.1.10:5000`，除了通道 C，再创建一条通向另一对端的通道 D。

```text
SharedUdpSocket
└── channels_by_pair_
    ├── (本地, 203.0.113.1:6000) → 处理器 C → 通道 C 的 Context
    └── (本地, 203.0.113.2:7000) → 处理器 D → 通道 D 的 Context
```

两个通道共用底层 UDP Socket，各自维护接收回调、早到包队列和关闭状态。若要向第一个对端传输音频、视频和控制数据，应用可以在通道 C 上运行自己的协议，按协议字段区分业务流。

```text
音频、视频、控制
        ↓
上层协议（例如支持外部数据报收发的 QUIC 协议栈）
        ↓
TransportChannel C
        ↓
SharedUdpSocket → 203.0.113.1:6000
```

Socket 不解析业务类型或 QUIC 连接 ID。若对端端口发生变化，旧地址对不会匹配新地址。新路径的发现、验证和接入需要单独处理。

### 5.2 从 TransportChannel::Create 到 RegisterChannel

[TransportChannel::Create](../../p2p/core/transport_channel.cc#L32) 校验端点并建立 `Context`。其中与数据投递相关的代码如下。

```cpp
base::StatusOr<std::unique_ptr<TransportChannel>> TransportChannel::Create(
    SharedUdpSocket::Ptr io,
    Address local,
    Address peer,
    ChannelId requested_id) {
  // ...
  // s 是当前通道的 Context。回调本身就存放在 Context 内，
  // 若在这里强捕获 s，会形成自引用。分发时由锁定的别名指针保证 p 有效。
  s->packet_callbacks.handler = [p = s.get()](auto& d) { return p->Deliver(d); };
  // 底层接收失败时，只有应用仍在订阅，才向它转发错误。
  s->packet_callbacks.error_handler = [p = s.get()](auto err) {
    if (auto c = p->callbacks) {
      // 在应用回调返回前保持活动操作计数，防止关闭时过早释放通道 ID。
      Context::Guard guard(*p);
      c->error(std::move(err));
    }
  };
  // 第一个参数给出路由键。第三个参数与 s 共享所有权，
  // 但指向 s 内的回调成员，这样锁定回调也会同时保活 Context。
  auto id = io->RegisterChannel({local, peer}, requested_id,
                                {s, &s->packet_callbacks});
  if (!id.ok()) {
    // 注册冲突时把错误交给调用方，不返回一条没有路由的通道。
    return id.status();
  }
  // requested_id 可以是 0，必须记录 RegisterChannel 实际分配的 ID。
  s->id = *id;
  return std::unique_ptr<TransportChannel>(new TransportChannel(std::move(s)));
}
```

[RegisterChannel](../../p2p/core/shared_udp_socket.cc#L216) 先检查地址对是否已使用，再从服务级预算中分配或保留 ID。检查通过后，Socket 将优先级 0、注册序号和处理器弱引用组成一条注册记录。

```cpp
base::StatusOr<ChannelId> SharedUdpSocket::RegisterChannel(
    const AddressPair& addresses,
    ChannelId id,
    const std::shared_ptr<const PacketHandlerCallbacks>& callbacks) {
  // 先查本 Socket 的地址表。即使申请了不同的 ID，同一地址对也只能有一条通道。
  if (channels_by_pair_.contains(addresses)) {
    ...  // 省略冲突日志。此时还没占用 ID，失败后该 ID 仍可用于其他地址对。
    return base::InvalidArgumentError("address pair conflict");
  }
  ...  // 第 5.3 节展开 ID 分配过程，只有分配成功才会继续。
  // 登记到地址表，优先级固定为 0。next_order_ 与通用列表共用，
  // 所以收包时可以直接比较通道和零优先级通用处理器的注册先后。
  channels_by_pair_.emplace(
      addresses, PacketHandlerRegistration{0, next_order_++, callbacks});
  // 地址表只保存回调弱引用。ID 交给 Context 保存，收包查表时无需使用它。
  return id;
}
```

| 信息 | 保存位置 | 作用 |
|---|---|---|
| 本地端点和远端端点 | `channels_by_pair_` 的键 | 决定数据报交给哪条通道 |
| `PacketHandlerRegistration` | `channels_by_pair_` 的值 | 决定分发顺序并定位回调 |
| `ChannelId` | 通道的 `Context::id` 和服务的 `PendingBudget::ids` | 标识通道并防止 ID 被提前复用，不参与收包查找 |

`TransportChannel` 是 `SharedUdpSocket` 的友元，可以直接使用私有回调类型。`{s, &s->packet_callbacks}` 构造临时的 `shared_ptr<const PacketHandlerCallbacks>`，指向 `packet_callbacks` 成员并与 `s` 共用控制块。注册结束后，只要通道仍持有 `Context`，Socket 就能通过弱引用锁定这个成员。通道无需另存一份公开的 `Subscription`。

### 5.3 地址对已经确定，为什么还要分配 ChannelId？

[SharedUdpSocket::RegisterChannel](../../p2p/core/shared_udp_socket.cc#L216) 在检查端点冲突后，从服务共享的 `PendingBudget` 中占用 ID。同一服务的不同 Socket 各自维护路由表，但不能同时使用同一个 ID。

```cpp
base::StatusOr<ChannelId> SharedUdpSocket::RegisterChannel(
    const AddressPair& addresses,
    ChannelId id,
    const std::shared_ptr<const PacketHandlerCallbacks>& callbacks) {
  // ...
  // 到这里已确认地址对可用。共享同一 budget 的 Socket 也共用这组 ID。
  auto& b = *budget_;
  // 未指定 ID 时，从共享的下一个候选值开始尝试。
  if (!id) {
    // 0 表示自动分配，不能作为结果。insert(...).second 为 false 表示已被占用。
    // 例如 next 为 5 且 5 已占用，循环会继续试 6，直到插入成功。
    while (!b.next || !b.ids.insert(b.next).second) {
      ++b.next;
    }
    // 成功的候选值已在 ids 中，先赋给本通道，再推进下次分配的起点。
    id.value = b.next++;
  } else if (!b.ids.insert(id.value).second) {
    // 显式 ID 冲突时拒绝创建，不自动换号。
    LOGE("TransportChannel duplicate id={}", id.value);
    return base::InvalidArgumentError("duplicate id");
  }
  // ...
}
```

地址对负责在一个 Socket 上找通道，ID 负责在整个服务中标识通道。关闭时可以先移除路由，再等发送和回调结束后归还 ID。第 9 节会沿关闭流程说明这两个时间点。

### 5.4 地址命中后，如何调用通道 C？

[DispatchChannel](../../p2p/core/shared_udp_socket.cc#L247) 用数据报实际到达的本地地址和对端地址组成 `AddressPair`，比较时包含端口和 IPv6 作用域 ID。只有一条路由时直接比较键，多条路由时按键查哈希表。

```text
数据报 → 匹配 (本地, 203.0.113.1:6000) → 检查注册序号 → 锁定处理器
      → 通道 C 的 Context::Deliver → 交给应用、暂存或丢弃
```

未匹配或尚未轮到该处理器时，函数返回 `false`，由外层继续分发。匹配且符合顺序后，`registration.callbacks.lock()` 临时保活整个上下文。即使应用在回调里关闭通道、删除路由，当前回调仍能安全返回。通道 C 暂停接收时也会消费匹配的数据报，避免其他处理器再次认领。

现在可以解释第 1 节的业务包了。A、B 没有认领它，C 的地址匹配，Socket 就能调用 C。还有一个问题留给分发器决定。如果同一端口还有优先级为 0 或负数的观察者，应该先调用谁？

<a id="dispatch"></a>

## 6. DispatchPackets 如何逐包分发？

**`DispatchPackets` 只遍历 `packet_handlers_` 指向的列表，业务通道则要通过 `channels_by_pair_` 单独查找。** 两个成员都定义在 [SharedUdpSocket](../../p2p/core/shared_udp_socket.h#L153) 中。

| 本章用语 | 成员及类型 | 收包时怎样使用 |
|---|---|---|
| 通用处理器列表 | `packet_handlers_`，类型为 `std::shared_ptr<PacketHandlerList>` | `auto snapshot = packet_handlers_;` 保留列表，`for (const auto& r : *snapshot)` 依次访问注册记录 |
| 地址对路由表 | `channels_by_pair_`，类型为 `std::unordered_map<AddressPair, PacketHandlerRegistration, AddressPairHash>` | `DispatchChannel` 用 `{*d.info.local_address, d.peer}` 匹配一条业务通道记录 |

`PacketHandlerList` 是 `std::vector<PacketHandlerRegistration>` 的别名。两边的记录都有 `priority` 和 `order`，所以即使分开存储，也能确定同一份包的处理顺序。

### 6.1 先排出一份包的处理顺序

假设在一个新 Socket 上依次注册 L、A、C、H，序号从 0 开始。这个例子中的 A 是零优先级观察者，C 是唯一的业务通道。假设当前包的地址对匹配 C。

| 名称 | 用途 | `priority` | `order` | 存放位置 |
|---|---|---:|---:|---|
| L | 低优先级处理器，接收前面没人认领的包 | -1 | 0 | `packet_handlers_` |
| A | 普通观察者 | 0 | 1 | `packet_handlers_` |
| C | 业务通道 | 0 | 2 | `channels_by_pair_` |
| H | 高优先级处理器，例如 STUN 事务 | 100 | 3 | `packet_handlers_` |

先比较 `priority`，数值大的先执行。只有优先级相同，才比较 `order`，先注册的先执行。业务通道的优先级固定为 0。

```text
SharedUdpSocket
├── packet_handlers_  →  PacketHandlerList
│   ├── [0]  H  (priority=100, order=3)
│   ├── [1]  A  (priority=0,   order=1)
│   └── [2]  L  (priority=-1,  order=0)
│
└── channels_by_pair_
    └── (local, peer)  →  C  (priority=0, order=2)
```

#### 为什么遍历 `*snapshot` 只有 H → A → L，看不到 C？

**`snapshot` 只指向通用处理器列表。** 注册时，[RegisterPacketHandler()](../../p2p/core/shared_udp_socket.cc#L124) 把 H、A、L 按优先级插入 `*packet_handlers_`。[RegisterChannel()](../../p2p/core/shared_udp_socket.cc#L216) 只把 C 写入 `channels_by_pair_`，用地址对作为键。A 和 C 虽然都是零优先级，却走了不同的注册入口。

```cpp
void SharedUdpSocket::DispatchPackets(base::ReceiveBatch b) {
  // 每份包单独取快照。上一份包的回调新增的注册从下一份包起才可见。
  for (auto& d : b.packets()) {
    // ...
    // 此处已跳过通用列表为空的情况。复制指针即可保留当前列表的布局。
    auto snapshot = packet_handlers_;
    // 解引用得到 PacketHandlerList，r 只会依次引用 H、A、L。
    // 即使地址匹配 C，也要在循环内另调 DispatchChannel() 才能找到它。
    for (const auto& r : *snapshot) {
      // ...
    }
    // ...
  }
}
```

`auto snapshot = packet_handlers_;` 复制的是 `shared_ptr`。赋值后，两个指针指向同一个列表。即使当前包的地址对匹配 C，循环变量 `r` 也只会依次取到 H、A、L。

```text
snapshot ──────────┐
packet_handlers_ ──┴──► [ H, A, L ]       for 循环逐项访问

channels_by_pair_ ────► (local, peer) → C  DispatchChannel() 按地址对查找
```

#### C 怎样排到 A 和 L 之间？

**优先级决定谁先看包，回调的返回值决定还要不要继续。** 返回 `true` 表示已经认领这份包，分发到此结束。返回 `false` 表示允许后面的处理器继续检查。

沿用上例，H 是等待 STUN 响应的事务，A 是只统计包数的观察者。看同一个 Socket 收到的两份包。

- **第一份是 H 等待的 STUN 响应。** H 核对来源、事务 ID 等信息后确认匹配，返回 `true`。这一份只调用 H，连 A 都不会执行。
- **第二份是发给通道 C 的业务数据。** H 发现它不符合本次 STUN 响应的条件，返回 `false`。A 统计完包数后仍要让业务层收到数据，因此也返回 `false`。循环这才走到 L。

第二份包的下一条列表记录是 L，为什么接下来执行的回调却是 C？**取出 L 和调用 L 是两个动作。程序在这两个动作之间检查通道。**

```text
调用 H，检查是否为本次 STUN 响应
        ├── true  → H 已认领，本包结束
        └── false → 继续
        │
        ▼
取出 A，先查同级通道               C 比 A 注册得晚，暂不调用 C
        │
        ▼
调用 A，统计包数
        └── false → A 只观察，允许继续分发
        │
        ▼
for 循环取出下一条记录 L            此时只是拿到了 L 的回调
        │
        ▼
DispatchChannel() 查地址表          有没有优先级高于 L 的匹配通道？
        │
        ├── 匹配到有效的 C ──► 调用 C ──► 返回 true ──► break，跳过 L
        │
        └── 没有匹配通道 ────► 返回 false ──► 调用 L
```

**为什么在 A 前查到 C 时先执行 A，到了 L 前却先执行 C？**

| 比较谁 | 怎么决定谁先处理 | 结果 |
|---|---|---|
| A 和 C | 优先级都是 0，才需要看注册序号。A 是 1，C 是 2 | A 先于 C |
| C 和 L | C 的优先级是 0，L 是 -1。即使 L 最早注册，也要让优先级高的先处理 | C 先于 L |

合起来就是 **A 先于 C，C 先于 L**。这说明谁有权先处理这份包。只要其中一个回调认领了包，后面的回调就不会执行。

#### 图中的 H、A 和 C 分别在哪一行调用？

**H 和 A 都在 [第 197 行](../../p2p/core/shared_udp_socket.cc#L197) 的 `callbacks->handler(d)` 执行。** 每轮循环都从当前记录 `r` 取出回调对象，因此同一行代码第一轮调用 H，第二轮调用 A。C 走另一条路径，由 [第 192 行](../../p2p/core/shared_udp_socket.cc#L192) 进入 `DispatchChannel()`，最终在[第 271 行](../../p2p/core/shared_udp_socket.cc#L271) 调用通道回调。

| 图中的动作 | 对应源码 | 这一轮发生了什么 |
|---|---|---|
| 调用 H，检查 STUN 响应 | [第 188 行](../../p2p/core/shared_udp_socket.cc#L188) → [第 197～200 行](../../p2p/core/shared_udp_socket.cc#L197) | H 的优先级为 100，跳过通道检查。H 返回 `true` 就退出循环，返回 `false` 则进入下一轮 |
| 取出 A，先查同级通道 | [第 181～182 行](../../p2p/core/shared_udp_socket.cc#L181) → [第 188～192 行](../../p2p/core/shared_udp_socket.cc#L188) | 取出 A 的回调对象，再用 A 的序号 1 查通道。C 的序号为 2，[第 266～267 行](../../p2p/core/shared_udp_socket.cc#L266) 返回 `false`，尚未调用 C |
| 调用 A，统计包数 | [第 197 行](../../p2p/core/shared_udp_socket.cc#L197) | 这次 `callbacks` 指向 A。A 计数后返回 `false`，循环继续取 L |
| 取出 L，先调用 C | [第 192～194 行](../../p2p/core/shared_udp_socket.cc#L192) | 用本包上限 4 查通道。C 的序号 2 小于 4，C 接管本包后执行 `break`，这一轮不会走到第 197 行 |

**STUN 判断和计数写在哪里？** H 的判断写在 [Bind() 注册的回调](../../p2p/stun/stun.cc#L43)中。A 是本例为了说明同级排序而设定的零优先级观察者。仓库里可以对照 [Transactions() 中的计数回调](../../tests/m2.cc#L406)，它执行 `++observed` 后返回 `false`。该测试注册的优先级是 200，本例用的是 0。

```cpp
void SharedUdpSocket::DispatchPackets(base::ReceiveBatch b) {
  for (auto& d : b.packets()) {
    // ...
    const auto limit = next_order_;  // 本包开始时为 4。
    // ...
    bool consumed = false;
    bool checked_channels = false;
    // 第 181 行。上一轮没有 break，就从 [H, A, L] 中取下一条记录。
    for (const auto& r : *snapshot) {
      // 第 182 行。每轮重新取得回调对象，决定下面第 197 行会调用谁。
      auto callbacks = r.callbacks.lock();
      ...  // 省略跳过失效订阅的分支。

      // 第 188 行。第一轮 H 的优先级为 100，跳过整个 if，直接到第 197 行。
      if (r.priority <= 0 && !checked_channels) {
        // 第二轮 A 的优先级为 0，标志为 false，传 r.order = 1。
        // 第三轮 L 的优先级为 -1，标志为 true，传 limit = 4。
        checked_channels = r.priority < 0;
        // 第 192 行。A 这一轮，C 尚未轮到，返回 false，继续到第 197 行。
        // L 这一轮，若有效通道 C 匹配，就在 DispatchChannel 内调用 C。
        if (DispatchChannel(d, checked_channels ? limit : r.order)) {
          consumed = true;
          break;  // C 已接管本包，跳过 L。
        }
      }

      // 第 197 行。第一轮调用 H 检查 STUN 响应，第二轮调用 A 计数。
      // 第三轮只有在通道未接管本包时才会走到这里调用 L。
      if (callbacks->handler(d)) {
        consumed = true;
        break;
      }
      // handler 返回 false 时跳过上面的 if 体，自然进入下一轮。
    }
    // ...
  }
}
```

把循环取出的记录和真正调用的回调分开看，就能读出下面三种结果。

| 当前包 | 循环依次取到的记录 | 实际调用的回调 |
|---|---|---|
| H 等待的 STUN 响应 | H | **H** |
| 业务数据，地址对匹配有效通道 C | H → A → L | H → A → **C** |
| H 不认领，地址对也没有匹配通道 | H → A → L | H → A → **L** |

当前实现中，[TransportChannel::Context::Deliver()](../../p2p/core/transport_channel.cc#L252) 即使缓存或丢弃数据报也会返回 `true`，表示这份包已由通道接管。因此一旦调用 C，同一份包就不会再交给 L。

### 6.2 为什么检查过通道，还可能需要再查一次？

[DispatchChannel](../../p2p/core/shared_udp_socket.cc#L247) 每次用当前包的地址对最多找到一条通道。它的第二个参数是**注册序号的上限，不包含上限本身**。找到通道后还要判断它是否排在这个上限之前。

```cpp
bool SharedUdpSocket::DispatchChannel(const base::ReceivedDatagram& d,
                                      uint64_t limit) {
  // 没有任何业务通道时，交还给 DispatchPackets() 继续尝试通用处理器。
  if (channels_by_pair_.empty()) {
    return false;
  }
  // 本地端点取自本包实际到达的目的地址，不能拿通配绑定地址代替。
  const AddressPair addresses{*d.info.local_address, d.peer};
  auto it = channels_by_pair_.begin();
  if (channels_by_pair_.size() == 1) {
    // 只有一条路由时直接比较两个端点，省去哈希计算。仍需验证地址对。
    if (it->first != addresses) {
      return false;
    }
  } else {
    // 多条路由按完整地址对查表，无需遍历其他通道或比较 ChannelId。
    it = channels_by_pair_.find(addresses);
    if (it == channels_by_pair_.end()) {
      return false;
    }
  }
  // 命中地址只说明找到了 C。还要检查它能不能在这次调用中执行。
  const auto& registration = it->second;
  // 上限不包含自身。C.order = 2，在 A 前传 1 时被挡住，在 L 前传 4 时通过。
  if (registration.order >= limit) {
    return false;
  }
  // 先保活 Context，再进入可能关闭通道或引发哈希表扩容的回调。
  // lock() 失败时 && 短路，返回 false。成功时直接返回通道的处理结果。
  auto callbacks = registration.callbacks.lock();
  return callbacks && callbacks->handler(d);
}
```

外层函数在每份完整数据报开始时记录 `limit = next_order_`。本例已经分配了 0、1、2、3，所以 `limit = 4`。调用时可以传入两个不同的上限。

| 调用 | 这次要回答的问题 | 代入 C 的序号 2 |
|---|---|---|
| `DispatchChannel(d, A.order)` | C 应该排在同级的 A 前面吗？ | `2 < 1` 不成立，先让 A 处理 |
| `DispatchChannel(d, limit)` | C 在本包开始前就注册了吗？ | `2 < 4` 成立，可以调用 C |

第一次返回 `false` 时，C 可能已经匹配了地址，只是还没轮到它。**查过地址表和执行过通道回调是两回事。** 下面两种情况的区别只在于，循环还有没有机会在结束前传入完整的 `limit`。

### 6.3 为什么遇到第一个负优先级处理器时，要先查通道？

如果沿用检查 A 时的做法，把 `L.order = 0` 传给 `DispatchChannel()`，那么 C 必须满足 `2 < 0` 才能执行。这样一来，最早注册的 L 就可以抢先消费数据报，优先级更高的 C 反而收不到包。**只有同级时才用注册先后决定顺序。** 所以在第一个有效的负优先级处理器执行前，代码改用本包的 `limit = 4`。

如果地址对没有对应通道，最后一次检查就会返回 `false`，这时才调用 L。列表已经按优先级降序排列，L 后面也都是负优先级。此后新注册的通道又都满足 `order >= limit`，不能接收当前包，因此无需重复查表。

### 6.4 为什么循环结束后还要补查？

现在只取消 L 的订阅，其他注册顺序保持不变。假设 H、A 仍然返回 `false`。此时只有两条有效的通用记录。

```text
有 L     H → A → 走到 L，先用 limit 查 C → C 消费，跳过 L
没有 L   H → A → 循环结束，用 limit 查 C → C 消费
```

没有 L 时，循环里最后一次查通道用的是 `A.order = 1`。当时 C 要排在 A 后面，所以没有执行。若循环结束就直接处理下一份包，C 会被漏掉。循环后的代码负责补上这个位置。

```cpp
void SharedUdpSocket::DispatchPackets(base::ReceiveBatch b) {
  for (auto& d : b.packets()) {
    // ...
    // 保存本包开始时的序号上限。补查时不能重新读取可能已经增长的 next_order_。
    const auto limit = next_order_;
    // ...
    for (const auto& r : *snapshot) {
      // 例如快照只有 H 和 A，H 不查通道，A 只允许比它更早注册的通道先执行。
      // ...
    }
    // 前面无人认领，且尚未用完整上限查过。两个条件缺一不可，
    // 否则可能把已消费的包再次分发，或重复一次已经完成的查找。
    if (!consumed && !checked_channels) {
      // 这次传 4 而非 A.order = 1，注册序号为 2 的 C 终于可以执行。
      DispatchChannel(d, limit);
    }
    // ...
  }
}
```

| 判断 | 含义 |
|---|---|
| `!consumed` | 前面没人认领当前包，可以继续分发 |
| `!checked_channels` | 还没在第一个有效的负优先级处理器前，用完整的 `limit` 查过通道 |

`checked_channels` 是理解这段代码的关键。它在遇到第一个有效的负优先级处理器时才置为 `true`。之前即使按多个零优先级处理器的 `order` 查过通道，它仍然是 `false`。

如果列表里只有 H，H 返回 `false` 后也要补查，因为循环中一次都没有查过通道。如果通用列表一开始就是空的，代码直接调用 `DispatchChannel(d, limit)`，随后处理下一份包。

### 6.5 对照源码看每份包的执行过程

下面沿用第 6.1 节的例子，为 [DispatchPackets()](../../p2p/core/shared_udp_socket.cc#L156) 补上中文注释，仅省略告警日志。外层循环每次取一份数据报，内层循环每次取一条通用注册记录。**内层的 `break` 会结束回调遍历，之后仍要判断是否补查通道、是否清理过期记录。**

```cpp
void SharedUdpSocket::DispatchPackets(base::ReceiveBatch b) {
  // ① 同一批次里的数据报可能来自不同对端，每份包都要独立匹配和分发。
  for (auto& d : b.packets()) {
    // 载荷被截断时，处理器拿不到完整内容。控制信息被截断或缺少本地
    // 目的地址时，无法可靠地确定 (local, peer)。三种情况都跳过整份包。
    if (d.payload_truncated || d.control_truncated || !d.info.local_address) {
      // 省略限频告警，避免大量异常包反复打印日志。
      // ...
      continue;  // 外层循环：取下一份包，通用处理器和业务通道都不接收本包。
    }

    // ② 在执行任何回调前，记下下一个可分配的注册序号。
    // 例中 L、A、C、H 已用掉 0～3，所以 limit = 4。
    // 即使回调在分发中途替换了通道，新通道的 order >= 4，也接不到本包。
    const auto limit = next_order_;
    if (packet_handlers_->empty()) {
      // 没有通用处理器，就没有优先级需要比较，也无需保存列表快照。
      // 直接按本包的地址对查通道。即使没匹配到，也没有其他回调可试。
      DispatchChannel(d, limit);
      continue;
    }

    // ③ 复制 shared_ptr，让本轮遍历使用的列表一直存活，避免复制整个 vector。
    // 回调期间若新增通用处理器，RegisterPacketHandler() 会改写另一份列表。
    // 本轮仍遍历 [H, A, L]。C 只在 channels_by_pair_ 中，须单独查找。
    auto snapshot = packet_handlers_;
    // 这三个标志只对当前包有效，处理下一份包时重新初始化。
    // expired：本轮是否遇到了失效的弱引用，决定末尾是否需要清理列表。
    bool expired = false;
    // consumed：是否已有回调返回 true，决定退出内层循环后能否再分发。
    bool consumed = false;
    // checked_channels：是否已用完整的 limit 检查通道。
    // 用零优先级处理器的 r.order 查过通道后，这个标志仍为 false。
    bool checked_channels = false;

    // ④ 按优先级从高到低遍历通用记录，同级按注册先后遍历。
    for (const auto& r : *snapshot) {
      // 快照只保留注册记录。前面的回调可能已释放当前订阅的最后一个句柄。
      // 轮到 r 时才尝试取得强引用，成功后回调对象至少存活到本轮结束。
      auto callbacks = r.callbacks.lock();
      if (!callbacks) {
        // 遍历中删除 vector 元素会使迭代器失效，先记下清理需求。
        expired = true;
        continue;  // 内层循环：仍处理同一份包，只跳过这一条失效记录。
      }

      // ⑤ 先判断通道有没有资格排在当前通用处理器 r 前面。
      // 通道优先级固定为 0。遇到 H(100) 时跳过整个 if，直接调用 H。
      // 若已用完整的 limit 检查过，后续负优先级处理器前也无需重复查表。
      if (r.priority <= 0 && !checked_channels) {
        // 遇到 A(0)：标志为 false，下面传 A.order = 1。同级按先后排序，
        // C.order = 2，2 < 1 不成立。查到了 C 也不调用它，接着调用 A。
        //
        // 遇到 L(-1)：标志为 true，下面传本包的 limit = 4。
        // C 的优先级高于 L，无需比较 L.order。2 < 4 成立，先调用 C。
        checked_channels = r.priority < 0;
        if (DispatchChannel(d, checked_channels ? limit : r.order)) {
          // C 已接管本包。记下结果，防止退出循环后再次补查通道。
          consumed = true;
          break;  // 此时 r 仍是 L，下面的 L 回调不会执行。
        }
      }

      // ⑥ 走到这里才调用当前通用处理器。若返回 false，继续下一条记录。
      // 例如 H 和 A 都返回 false，且本包没有匹配通道，才会走到 L 的回调。
      if (callbacks->handler(d)) {
        // 通用处理器也可以独自认领本包。例如 H 认领 STUN 响应后，
        // A、C、L 都不应再收到它，循环结束后也不能补查 C。
        consumed = true;
        break;
      }
    }

    // ⑦ 如果列表只有 H 和 A，两者都返回 false，循环就结束了。
    // 在 A 前只用上限 1 查过，排在 A 后面的 C 还没获得机会。
    // 此时用完整的上限 4 补查。后面已没有候选回调，无需保存返回值。
    if (!consumed && !checked_channels) {
      DispatchChannel(d, limit);
    }

    // ⑧ 内层循环已结束，以下三个条件同时满足时才原地清理 vector。
    // expired：遇到过失效记录，值得再扫描一次。
    // snapshot == packet_handlers_：Socket 仍在使用这份列表。
    //   如果回调期间注册了新处理器并换了列表，就让旧快照自然释放。
    // use_count() == 2：只有 Socket 和本地 snapshot 持有这份列表。
    //   若回调重入分发，外层循环可能仍在遍历它，此时删除元素会破坏外层遍历。
    if (expired && snapshot == packet_handlers_ && snapshot.use_count() == 2) {
      // 删除时重新检查每条弱引用，也能清掉本轮稍后才失效的记录。
      std::erase_if(*snapshot,
                    [](const auto& r) { return r.callbacks.expired(); });
    }
    // 本包处理完毕。下一份包重新读取 next_order_ 和当前通用列表。
  }
}
```

**回调中替换通道会怎样？** 假设 H 在处理当前包时关闭 C，又为同一个地址对注册新通道 N。N 的序号是 4，正好等于本包的 `limit`，所以这份包不能交给 N。下一份包会重新读取 `next_order_`，即使它在同一个接收批次里，也可以匹配 N。可对照 [CheckOrder 测试](../../tests/socket_dispatch.cc#L163)里的替换场景。

### 6.6 一次回调里同时新增和取消订阅

下面换一个只涉及通用处理器的例子，假设没有匹配的业务通道。批次包含 P1、P2，初始列表为 A(100)、B(50)、E(0)，括号里是优先级。处理 P1 时，A 注册 D(80) 并保存句柄，同时释放 B 的最后一个句柄。假设没有其他强引用持有 B，A 返回 `false`。

| 时刻 | 当前动作 | 结果 |
|---|---|---|
| ① | P1 获取快照 | 候选顺序是 A、B、E |
| ② | A 注册 D | 当前列表变为 A、D、B、E，P1 仍遍历旧列表 |
| ③ | A 释放 B 后返回 | 旧列表中 B 的弱引用无法提升，P1 跳过 B，继续交给 E |
| ④ | P2 获取快照 | 依次尝试 A、D。若 D 返回 `true`，本包分发结束 |
| ⑤ | 下一次清理 | 注册新处理器，或安全遍历到失效项后，清除 B 的旧注册记录 |

如果 A 取消的是自身，`callbacks` 已经临时持有 A，当前调用能够执行完毕。整个过程发生在同一个 Executor 线程上。列表快照解决回调重入造成的遍历失效问题，不提供并发读写保护。

把上表中的两个列表画出来，可以看到 `snapshot` 和 `packet_handlers_` 是从哪一步开始分开的。

```text
P1 开始
    snapshot ──────────┐
    packet_handlers_ ──┴──► [ A, B, E ]

A 注册 D，随后释放 B 的最后一个句柄
    P1 的 snapshot ───────► [ A,    B×, E ]   → A 返回 false 后轮到 E
    packet_handlers_ ─────► [ A, D, B×, E ]

P2 开始
    新 snapshot ───────┐
    packet_handlers_ ──┴──► [ A, D, B×, E ]   → A 返回 false 后轮到 D
```

`B×` 表示注册记录仍在，回调对象已经销毁。P1 看不到新增的 D，也不会调用已经失效的 B。

### 6.7 底层接收错误为什么要通知所有订阅？

普通数据报按优先级匹配，遇到首个消费者就停止。[DispatchError](../../p2p/core/shared_udp_socket.cc#L276) 收到的是 Socket 级错误，需要通知所有有效订阅。它把通用处理器和通道的注册记录复制到同一份临时快照里，按优先级降序、同级注册序号升序排列。逐项提升弱引用后，仅调用仍然存在的 `error_handler`。这种排序只发生在错误路径上。

[`shared_udp_socket.cc:276–297`](../../p2p/core/shared_udp_socket.cc#L276)

```cpp
void SharedUdpSocket::DispatchError(base::Status err) {
  // 这里处理整个 Socket 的接收失败，没有某一份数据报可用于筛选地址对。
  LOGE("SharedUdpSocket receive failed: port={}, error={}", local_.port(),
       err.ToString());
  // 注意这里有解引用符 *，复制出独立的 vector。接下来追加通道和排序
  // 都只影响这份临时数组，原来的通用列表不会混入业务通道。
  auto snapshot = *packet_handlers_;
  // 一次预留两边的总记录数，避免逐条追加通道时反复扩容。
  snapshot.reserve(snapshot.size() + channels_by_pair_.size());
  for (const auto& [addresses, registration] : channels_by_pair_) {
    snapshot.push_back(registration);
  }
  // 哈希表遍历顺序没有业务含义，用优先级和注册序号恢复通知顺序。
  std::sort(snapshot.begin(), snapshot.end(), [](const auto& a, const auto& b) {
    // 先按优先级降序，再按两类注册共用的 order 升序。
    return a.priority != b.priority ? a.priority > b.priority
                                    : a.order < b.order;
  });
  for (const auto& r : snapshot) {
    // 前面的回调可能关闭后面的通道，因此到调用前才提升弱引用。
    if (auto callbacks = r.callbacks.lock(); callbacks && callbacks->error_handler) {
      // 错误回调可省略。有效且提供了回调的订阅都要通知，不能在首个回调后 break。
      callbacks->error_handler(err);
    }
  }
}
```

两个通道可在同一个 Socket 上分别与两个对端通信。来自第一个对端的数据报只匹配对应的通道。若底层接收失败，两个通道都会收到通知，前提是轮到各自回调时订阅仍有效。

以 STUN 为例，[错误回调](../../p2p/stun/stun.cc#L70-L76) 在事务尚未完成时触发 `ready`，让协程返回默认结果。只有三次响应等待都耗尽才标记超时。即使有多笔事务共享 Socket，每笔仍有自己的等待状态。

回到开头的业务包。A 和 B 都没有认领，C 的地址匹配，`DispatchPackets` 在 C 返回 `true` 后停止分发。要知道应用是否已经拿到数据，还得继续看 C 的接收状态。

<a id="delivery"></a>

## 7. 通道认领了包，应用什么时候收到？

`true` 只说明该包的分发到此结束。业务通道可能已经把包交给应用，也可能将它放进早到包队列，或因队列已满而丢弃。若所有处理器都返回 `false`，当前函数也不会保留这份包。排查丢包时，应分别观察元数据检查、匹配结果以及消费后的处理。

```text
通道处理器匹配到数据报 → Context::Deliver
    ├── 已安装接收回调 ────────────────► 直接交付，不占配额
    ├── 已暂停接收或正在关闭 ──────────► 丢弃
    └── 还没首次开始接收
        └── 通道和共享的包数、字节数都允许入队？
            ├── 否 ────────────────────► 丢弃新包，保留旧包
            └── 是 → 复制载荷 → 入队并增加计数
                                ├── StartReceive → Pop → 交付
                                └── Close        → 批量归还额度并丢弃
```

### 7.1 首次订阅前，为什么需要复制载荷？

假设通道 C 已经注册。第一份业务包到达时，应用还没调用 `StartReceive`。第二份包到达时，应用已经开始接收。两份包走的是同一条路由，差别在于回调是否就绪。

```text
业务对端                    本地通道 C                     本端应用
  │                             │                           │
  │                             │◄──── Create，注册处理器 ───┤
  ├──── 第一份业务数据 ─────────►│                           │
  │                             ├─ 配额充足，复制并入队      │
  │                             │◄──── StartReceive ────────┤
  │                             ├─ Pop，归还配额             │
  │                             ├──── 交付第一份数据 ───────►│
  ├──── 第二份业务数据 ─────────►│                           │
  │                             ├──── 直接交付第二份数据 ───►│
```

底层批次中的 `payload` 是借用的字节视图。同步读取、解码和比较可以直接使用。若要跨过接收回调保存原始数据，必须在返回前复制载荷。仅复制 `ReceivedDatagram` 描述符仍然会引用原缓冲区。因此早到包入队时需要复制载荷，交付时再建立指向副本的视图。

### 7.2 PendingBudget 如何限制早到包？

[PendingBudget 的定义](../../p2p/core/shared_udp_socket.h#L16) 把八个字段放在同一个服务级对象里。先区分上限和用量，再看数据实际存在哪里。

| 字段 | 默认值 | 作用 |
|---|---:|---|
| `channel_bytes` | 65,536 字节 | 单个通道最多保留 64 KiB 有效载荷 |
| `channel_packets` | 64 | 单个通道最多排队 64 份数据报 |
| `total_bytes` | 4,194,304 字节 | 全部共享通道累计最多保留 4 MiB 有效载荷 |
| `total_packets` | 4,096 | 全部共享通道的排队包数上限 |
| `bytes` | 0 | 全部通道队列中的有效载荷字节总数 |
| `packets` | 0 | 全部通道队列中的数据报总数，含零长度包 |
| `ids` | 空集合 | 所有仍被占用的通道 ID，包括正在收尾的通道 |
| `next` | 1 | 下次自动分配 ID 的起始候选值 |

同一服务下的 Socket 应传入同一个 `std::shared_ptr<PendingBudget>`。若分别调用 `make_shared`，它们即便运行在同一个 Executor 上也独立计数。`Open` 只检查指针非空。纯 STUN 探测也要提供该对象，但 STUN 事务的响应和超时等待不会占用早到包配额。

配额由多个通道共同记账，数据仍然放在各自的队列里。下面沿着 C 的 `Deliver` 看四个上限如何共同决定能不能入队。

数据实际保存在 [TransportChannel::Context](../../p2p/core/transport_channel.h#L82) 的 `queue` 中。下面的代码位于 `Deliver`，执行到这里时，端点匹配与通道选择已经完成。

[`transport_channel.cc:250–284`](../../p2p/core/transport_channel.cc#L250)

```cpp
bool TransportChannel::Context::Deliver(const base::ReceivedDatagram& d) {
  // 先保留回调对象，应用可在接收期间取消订阅。
  if (auto c = callbacks) {
    // 进入应用回调前登记活动操作，阻止关闭流程提前释放 ID。
    Guard g(*this);
    // 把当前包包装成长度为 1 的批次，沿用底层借用的载荷。
    // 应用若要在回调结束后使用数据，必须在返回前复制。
    c->receive(base::ReceiveBatch({&d, 1}));
  } else if (!started && !closing) {
    // 仅首次 StartReceive 之前允许缓存。StopReceive 后 started 仍为 true，
    // 因而暂停期间的包不会留给下一次订阅。关闭过程中也不再入队。
    auto& b = *io->budget_;
    auto n = d.payload.size();
    // queue.size() 和 bytes 统计本通道，b.packets 和 b.bytes 汇总整个服务。
    // 包数尚未加一，所以用 <。字节数已把 n 加进去，所以刚好等于上限也能入队。
    // 即使 n 为 0，空数据报仍然占一个包的位置。
    if (queue.size() < b.channel_packets && b.packets < b.total_packets &&
        bytes + n <= b.channel_bytes && b.bytes + n <= b.total_bytes) {
      // 仅在容量不足时增长，第一次最多预留 4 个位置。
      if (queue.size() == queue.capacity()) {
        const size_t capacity = queue.empty() ? 4 : queue.size() * 2;
        // 此后按两倍增长，但预留位置数不超过单通道包数上限。
        queue.reserve(std::min(capacity, b.channel_packets));
      }
      // 复制借用的载荷。原视图在底层批次结束后失效。
      queue.push_back({d, {d.payload.begin(), d.payload.end()}});
      // d 的元数据副本仍带着原来的借用视图，必须清空。
      // StartReceive 取出队列项后再用 item.bytes 重建视图。
      queue.back().packet.payload = {};
      // 入队后更新两层字节计数。本通道包数可由队列得到，服务总包数需单独加一。
      bytes += n;
      b.bytes += n;
      ++b.packets;
    } else {
      // 超限只丢当前包，连续丢包时限频告警。
      BASE_LOG_EVERY_N_SEC(Warning, 5,
                           "TransportChannel early packet dropped: id={}, "
                           "size={}, channel_packets={}, channel_bytes={}, "
                           "total_packets={}, total_bytes={}",
                           id.value, n, queue.size(), bytes, b.packets,
                           b.bytes);
    }
  }
  // 返回值告诉 DispatchPackets 本包已经由该通道接管。
  // 即使超限丢包或应用暂停接收，也不能让低优先级处理器再次认领它。
  return true;
}
```

包数使用 `<`，因为正在判断已有队列能否再加一个包。字节数使用 `<=`，因为表达式已经加上新包的长度。两类上限各有作用。即使零长度 UDP 包不增加 `bytes`，仍会占一个队列元素。字节上限仅统计载荷，不包含容器、地址元数据和分配器开销。

### 7.3 两个 Socket 共用一份预算，额度怎样归还？

假设通道 X、Y 分别位于不同 Socket，共享一份 `total_packets = 1` 的预算，其余上限保持默认。两个通道都已经创建，尚未调用自己的 `StartReceive`。

| 时刻 | 操作 | X 队列 | Y 队列 | 共享 packets / bytes |
|---|---|---:|---:|---:|
| t0 | 初始状态 | 0 | 0 | 0 / 0 |
| t1 | X 收到 2 字节 | 1 | 0 | 1 / 2 |
| t2 | Y 收到 8 字节，服务包数已达上限，新包丢弃 | 1 | 0 | 1 / 2 |
| t3 | X 首次开始接收，取出并交付旧包 | 0 | 0 | 0 / 0 |
| t4 | Y 又收到一份 8 字节的新包 | 0 | 1 | 1 / 8 |
| t5 | Y 在首次接收前关闭，清空队列 | 0 | 0 | 0 / 0 |

t3 通过 `Pop` 取出一个包。t5 由 `Close` 一次扣除未读包数 `queue.size() - head` 和剩余字节数 `bytes`。t2 已丢弃的数据不会在额度归还后重新出现。

[`transport_channel.cc:202–215`](../../p2p/core/transport_channel.cc#L202)

```cpp
TransportChannel::Context::Early TransportChannel::Context::Pop() {
  // 用递增前的 head 选中队首，移出载荷所有权。head 随即指向下一项。
  // 这样每次出队都不用 erase(begin()) 搬移后面的全部元素。
  auto item = std::move(queue[head++]);
  // 取完最后一个包后，和空 vector 交换以释放底层存储。
  // 开始接收后不再缓存早到包，继续保留容量也不会复用。
  if (head == queue.size()) {
    std::vector<Early>().swap(queue);
    head = 0;
  }
  // 进入用户回调前归还额度，回调中关闭只需处理剩余部分。
  auto& b = *io->budget_;
  // 分别扣减本通道和整个服务的字节数。空包的字节数为 0，包数仍需减一。
  bytes -= item.bytes.size();
  b.bytes -= item.bytes.size();
  --b.packets;
  // 返回值自己持有载荷，哪怕应用在回调里关闭通道，当前包也不会被清队列释放。
  return item;
}
```

[通道首次 StartReceive](../../p2p/core/transport_channel.cc#L96) 把 `started` 设为 `true`，按先进先出顺序调用 `Pop`，再用 `item.packet.payload = item.bytes` 重建视图。应用的回调可能在 `StartReceive` 返回前就被调用。之后显式 `StopReceive` 只清除回调，暂停期间的新包不会再次入队。

接收路径上，只有需要留到以后交付的业务载荷才会复制到通道队列。发送路径上也要考虑载荷能用多久，但决定它何时可以释放的是发送完成回调。

<a id="send"></a>

## 8. SendBatch 如何复用发送队列？

STUN 请求和业务包都经由 `SharedUdpSocket::SendBatch` 提交给底层 Socket。接收时使用的优先级和地址表不参与发送。

[`shared_udp_socket.h:78–81`](../../p2p/core/shared_udp_socket.h#L78)

```cpp
class SharedUdpSocket : public std::enable_shared_from_this<SharedUdpSocket> {
 public:
  // ...
  // d 是借用的批次视图。提交成功后，调用方要保持载荷有效且不修改，
  // 直到 cb 报告完成。多个通道通过同一底层 Socket 提交发送请求。
  base::Status SendBatch(std::span<const base::Datagram> d,
                         base::UdpSocket::SendBatchCallback cb) {
    // 移交完成回调并直接返回提交状态。提交失败不会再回调，
    // 提交成功仅表示底层接受了请求，实际发送结果由 cb 报告。
    return socket_->SendBatch(d, std::move(cb));
  }
  // ...
};
```

发送时有两个结果需要分别处理。

| 阶段 | 判断依据 | 数据生命周期 |
|---|---|---|
| 提交 | `SendBatch` 的返回状态 | 提交被拒绝时不会执行完成回调，调用方应立即处理失败 |
| 完成 | 已受理批次的完成回调 | 载荷须保持有效且内容不变，直到完成回调到达 |

[TransportChannel::SendBatch](../../p2p/core/transport_channel.cc#L139) 提交之前校验路径，提前增加 `active`。同步拒绝时回退计数，提交成功后则由完成回调中的 `Guard` 保护用户回调。即使回调里关闭通道，通道状态也能维持到回调返回。这就是已停止收包的通道仍可能占用 ID 和 Socket 引用的原因。

创建时缓存 `requires_source`。通配绑定下，发送方必须显式给出路径的本地 IP。具体绑定允许省略源地址。两种情况都要检查每一包的对端、接口和显式源 IP，避免批次末尾的错误路径漏检。

[`transport_channel.cc:288–309`](../../p2p/core/transport_channel.cc#L288)

```cpp
base::Status TransportChannel::Context::Validate(Batch packets) {
  // 已经开始关闭时，无需再遍历批次。
  if (closing) {
    BASE_LOG_EVERY_N_SEC(Error, 5, "TransportChannel send after close: id={}",
                         id.value);
    return base::FailedPreconditionError("channel closed");
  }
  // 每包都要校验，发现第一处错误就拒绝整个批次。
  for (auto& d : packets) {
    // ① 远端必须与通道的 peer 完全一致，也不允许单包另行指定网卡。
    if (d.peer != peer || d.interface_index ||
        // ② 显式提供源 IP 时，它必须与创建通道时选定的本地 IP 一致。
        (d.source_address && *d.source_address != local.host()) ||
        // ③ 建通道时若 io->local() != local，requires_source 就为 true。
        // 例如 Socket 绑定 0.0.0.0 而通道选定了具体 IP，此时省略源 IP 也要拒绝。
        (requires_source && !d.source_address)) {
      BASE_LOG_EVERY_N_SEC(Error, 5,
                           "TransportChannel invalid send path: id={}, "
                           "local={}, expected_peer={}, actual_peer={}",
                           id.value, local.ToString(), peer.ToString(),
                           d.peer.ToString());
      return base::InvalidArgumentError("wrong path");
    }
  }
  // 整批都符合通道路径才允许后续提交。Validate 本身不向发送队列写入数据。
  return base::Status();
}
```

接收侧的 `PendingBudget` 无法约束发送队列，也不统计 STUN 请求编码缓冲区。遇到发送积压时，需要查看提交结果和完成回调，调整早到包额度不会改变发送路径。

还有一种情况需要单独考虑。发送已经受理，应用却在完成回调到来之前销毁了通道句柄。这时谁保留发送所需的状态，什么时候才能复用通道 ID？

<a id="close"></a>

## 9. 从关闭一条通道到释放整个 Socket

通道 C 可以立即退出收包分发。已经受理的发送由完成回调持有 `Context`，等最后一个操作结束后才释放 ID。只要通道 D 还在使用同一个 Socket，底层收发就能继续。

### 9.1 StopReceive、Close 和 Finish 分别释放什么？

| 操作 | 地址对 (本地, 第一个对端) | 通道 C 的 ID |
|---|---|---|
| `StopReceive()` | 保留路由，暂停期间的包被丢弃 | 继续占用 |
| [Context::Close](../../p2p/core/transport_channel.cc#L219) | 调用 `UnregisterChannel({local, peer})` 立即移除路由 | 有操作尚未结束时继续占用 |
| [Context::Finish](../../p2p/core/transport_channel.cc#L190) 完成 | 可以继续使用已重新注册的路由 | 释放旧 ID |

关闭通道 C 不影响通道 D。若旧通道还有发送在途，可以用另一个 ID 重新注册同一地址对。旧通道最后只释放自己的 ID，不会再次删除路由。

### 9.2 句柄销毁后，谁保留通道状态？

业务方通过 `unique_ptr<TransportChannel>` 独占通道句柄。句柄内部的 [Context](../../p2p/core/transport_channel.h#L82) 保存这一个通道的地址、ID、处理器、接收回调、早到包队列、活动计数和关闭事件。多个通道可以持有同一个 `SharedUdpSocket`，每个通道都有自己的 `Context`。

```text
业务方 → 独占 TransportChannel → context_ ──┐
已受理发送的完成回调 ──────── 强引用 ────────┼─► Context ──► SharedUdpSocket
等待通道关闭的协程 ────────── 强引用 ────────┘      ▲
Socket 中的通道处理器 ────────────────── 弱引用 ────┘
```

通道句柄的[析构函数](../../p2p/core/transport_channel.cc#L26) 请求关闭通道，移除地址对路由。完成回调结束时 `Guard` 归还活动计数，最后一个操作退出后，`Finish` 释放通道 ID 和 Socket 引用并触发 `done`。即使应用在回调内关闭通道，也不会在本次回调结束前复用同一个 ID。

需要确认通道完成关闭时，在释放句柄前执行 `co_await channel->async_close()`。[async_close](../../p2p/core/transport_channel.cc#L184) 将 `context_` 按值传给 [Context::Wait](../../p2p/core/transport_channel.cc#L243)，协程请求关闭并等待本通道的 `done`。如果其他通道仍然持有 Socket，底层接收入口继续工作。底层释放完成由第 9.4 节的 `closed_event()` 单独通知。

### 9.3 谁持有 SharedUdpSocket？

| 成员或句柄 | 持有关系 | 设计后果 |
|---|---|---|
| `SharedUdpSocket::Ptr` | 多个调用方共享包装对象 | 最后一个强引用释放时才进入析构 |
| `socket_` | `unique_ptr` 独占底层 Socket | 析构时把所有权移交给关闭回调 |
| `executor_` | 借用所属 Executor | 创建、操作和最后释放都在所属线程进行，Executor 必须活到异步关闭完成 |
| `local_` | 保存绑定后查询到的本地地址 | 端口已经确定，IP 仍可能是通配地址 |
| `budget_` | 多个 Socket 可共享同一份配额及 ID 集合 | 同一个对象才构成同一统计范围 |
| `packet_handlers_` | 强持有列表，列表中的注册记录弱引用回调对象 | 遍历期间列表可以保持有效，处理器可以独立退出 |
| `Subscription` | 强持有回调对象 | 调用方保存句柄即可维持通用订阅 |
| `channels_by_pair_` | 每个地址对对应一条注册记录，弱引用通道回调 | 同一 Socket 上重复注册同一地址对会失败 |
| `closed_event_` | 可由等待方和关闭回调共同持有 | 包装对象析构后仍能发出关闭完成通知 |

这些成员对应三个不同的生命周期。订阅决定谁能处理包，Socket 引用决定底层 Socket 资源何时开始关闭，关闭事件告诉调用方何时可以结束等待。保存事件本身不会延长 Socket 的生命。

只有最后一个强引用释放后，`SharedUdpSocket` 才进入析构。此时调用方已经不能再向它索取关闭事件，因此需要提前保存事件。

### 9.4 调用方如何等待关闭完成？

[`main.cc:140–144`](../../examples/nat_detect/main.cc#L140)

```cpp
coro::Task<void> Run(base::Executor& e,
                     std::vector<std::string>& names,
                     int& code) {
  // ...
  // 先拷贝事件的共享指针，后面就不需要通过 Socket 访问它。
  auto closed_event = (*io)->closed_event();
  // 此时 io 仍持有包装对象，可以读取实际绑定地址。reset 后不能再这样访问。
  std::cout << "Primary socket: " << (*io)->local().ToString() << std::endl;
  // 等待当前探测结束，事务的局部订阅随之释放。
  auto result = co_await DetectNatType(*io, std::move(targets));
  // 释放 StatusOr 中保存的 Socket 强引用。只有最后一个持有者退出才触发析构。
  // 若保留这份引用就先等待事件，析构无法开始，等待也就无法结束。
  io->reset();
  // 挂起当前协程，允许 Executor 继续运行，直到关闭回调触发事件。
  // 事件独立于包装对象存活。被唤醒表示关闭回调已发出通知，结果要看关闭日志。
  co_await *closed_event;
  // ...
}
```

如果先等待事件，准备在等待结束后再释放自己持有的最后一个 Socket 引用，析构就无法开始。另一种常见情况是只释放局部变量，`StunServer::sockets_`、通道状态或另一个容器仍持有强引用。需要逐个检查持有者，单独释放订阅不会自动清空这些引用。

| 操作 | 可以确认的事实 | 还需要检查什么 |
|---|---|---|
| 释放最后一份订阅句柄 | 回调对象在活动引用结束后失效 | 其他处理器和 Socket 可以继续工作 |
| `co_await channel->async_close()` | 该通道已完成收尾，释放自己的 ID 和 Socket 引用 | 其他通道或事务可能仍在使用 Socket |
| `io->reset()` | 当前调用方释放了自己的强引用 | 这是否是最后一份强引用？ |
| `co_await *closed_event` | 底层 Socket 对象已经销毁 | 若还有其他 Socket，应分别等待它们完成关闭 |

### 9.5 析构函数怎样把清理工作交给完成回调？

[`shared_udp_socket.cc:21–51`](../../p2p/core/shared_udp_socket.cc#L21)

```cpp
SharedUdpSocket::~SharedUdpSocket() {
  // Open 可能在底层对象创建前失败，此时没有需要关闭的 Socket。
  if (!socket_) {
    LOGI("SharedUdpSocket destroyed before acquiring a UDP socket");
    return;
  }
  // 关闭回调仅保留端口号和所需对象，不再访问 this。
  const auto port = local_.port();
  LOGI("SharedUdpSocket destroying: port={}, starting async close", port);
  // 先借用地址调用底层 API，实际所有权仍由 unique_ptr 管理。
  auto* raw = socket_.get();
  // 发起关闭，平台仍可能有未结束的异步操作。
  raw->Close();
  // WaitClosed 注册完成回调。移动 socket_ 使底层对象活到回调执行时，
  // 复制 closed_event_ 和 port 使回调无需访问已经析构的包装对象。
  // mutable 允许回调修改捕获的 unique_ptr，主动控制释放和通知的先后顺序。
  auto status = raw->WaitClosed([socket = std::move(socket_),
                                 closed_event = closed_event_,
                                 port](base::Status result) mutable {
    // 先释放底层对象，再根据异步关闭状态记录结果。
    socket.reset();
    if (result.ok()) {
      LOGI("SharedUdpSocket closed: port={}", port);
    } else {
      LOGE("SharedUdpSocket close failed: port={}, error={}", port,
           result.message());
    }
    // 关闭结果即使为错误，也要通知等待方资源已释放。
    closed_event->trigger();
  });
  // status 表示注册回调是否成功，lambda 参数 result 才是底层关闭结果。
  // 若注册失败，这条分支只记录错误，并未在此触发 closed_event。
  if (!status.ok()) {
    LOGE("SharedUdpSocket WaitClosed failed: port={}, error={}", port,
         status.message());
  }
}
```

`raw` 只是访问底层对象的临时指针。`std::move(socket_)` 转移的是所有权，底层对象本身仍留在原地址。捕获的 `unique_ptr` 保证对象能留到关闭回调执行。`mutable` 允许回调修改按值捕获的指针，显式调用 `reset()` 控制销毁与通知的先后顺序。

```mermaid
sequenceDiagram
    participant C as 调用协程
    participant W as SharedUdpSocket
    participant U as 底层 UDP Socket
    participant H as 关闭完成回调
    participant E as 关闭事件
    C->>W: 获取 closed_event()
    W-->>C: 返回事件的共享引用
    C->>W: 释放最后一个强引用
    W->>U: Close()
    W->>U: WaitClosed 并移交所有权
    Note over C,E: 协程等待事件，Executor 继续处理完成通知
    U-->>H: 底层关闭完成
    H->>H: socket.reset() 销毁底层对象
    H->>E: closed_event->trigger()
    E-->>C: 等待结束
```

图中展示回调稍后完成的情形。完成通知由回调中持有的事件发出。回调根据传入的 `base::Status` 记录成功或失败。事件本身不携带状态，因此 `closed_event` 只能表示释放顺序已经走到通知点，不能用它判断此前所有发送是否成功。

图中的等待由调用协程通过事件完成。析构函数只负责发起关闭和安装回调，不会阻塞 Executor 线程。

<a id="verify"></a>

## 10. 用测试和日志验证运行顺序

排查时先确定问题发生在哪一步。包没有分给通道、通道暂时没有交付、应用已经释放通道，这三种情况在应用侧都可能表现为收不到数据。

### 10.1 按现象定位问题

| 现象 | 优先检查 |
|---|---|
| 注册成功却从来不回调 | 是否保存了 `Subscription`，是否有更高优先级处理器先返回 `true` |
| 抓包能看到响应，STUN 仍超时 | 包是否被截断、是否有本地地址、实际来源与事务 ID 是否符合当前请求 |
| 某个通道有空余容量仍丢包 | 查看共享 `bytes`、`packets`，以及通道是否已经执行过 `StopReceive` |
| 回调内注册了处理器却没收到当前包 | 当前包使用注册前的快照，观察下一份包 |
| 通道关闭后立刻复用 ID 失败 | 查看 `active` 是否归零、`Finish` 是否已执行 |
| 等待关闭事件一直不返回 | 查找仍持有 Socket 的通道、服务端、协程或容器，并确认 Executor 仍在运行 |

### 10.2 从 Socket 日志确认打开和关闭

`SharedUdpSocket` 使用 `base/logging.h` 的宏。宿主负责在开始工作前安装 `base::Logger`。`nat_detect` 和 `stun_server` 示例在创建 Executor 前安装 INFO 级控制台日志，日志输出到标准错误流。正常数据包、通用处理器注册、事务重试和匹配失败都不会产生逐包日志。

| 级别 | 日志内容 | 如何解读 |
|---|---|---|
| INFO | `constructed` → `receiving` | 构造完成时还没有绑定地址。看到 receiving 才说明绑定和接收启动都成功 |
| INFO | `destroying` → `closed` | 前者开始异步关闭，后者表示完成回调已销毁底层对象。可通过端口对应两条记录 |
| WARN | `dropped datagram` | 载荷或控制信息被截断，或缺少本地地址。使用 base 的限频宏，同一调用点跨 Socket 共享 5 秒窗口，日志条数不能用作丢包计数 |
| ERROR | `Open`、绑定、地址查询、目的地址能力、启动接收或运行期间接收失败 | 在失败位置记录原因。一次 Socket 级接收错误只在分发给各处理器前记录一次 |
| ERROR | `WaitClosed failed` 或 `close failed` | 前者代表注册完成回调失败，后者代表回调已执行但底层返回错误 |

如果打开底层对象之前就失败，析构会记录未取得 UDP Socket 并直接返回。若绑定失败，关闭日志中的端口可能为 0，此时应查看更早的绑定错误记录。

### 10.3 怎样读懂通道的关闭日志？

[TransportChannel](../../p2p/core/transport_channel.cc#L17) 的日志用 `id` 关联同一通道的事件。构造成功时还会记录本地地址和对端地址。接收启动时记录早到包数量和字节数。开始关闭时的 `active` 反映当时尚未完成的操作和回调数量。

```text
显式等待关闭 → closing → 等待 active 归零 → closed → 释放句柄 → destroying
直接释放句柄 → destroying → closing → 等待 active 归零 → closed
```

`destroying` 表示句柄正在析构，`closing` 是首次提出关闭请求，`closed` 表示通道已归还 ID 并释放自身的 Socket 引用。关闭幂等，重复调用不会重复打印后两项。同一 Socket 还有其他使用者时，通道的 `closed` 可以早于底层 Socket 的关闭日志。

| 级别 | 通道事件 | 频率 |
|---|---|---|
| INFO | 构造、启动接收、停止接收、首次关闭请求、关闭完成、析构 | 按生命周期和实际状态变化记录 |
| WARN | 首次接收前的缓存额度不足，丢弃新包 | 同一调用点每 5 秒最多一条 |
| ERROR | 创建失败、重复 ID、路径冲突、接收回调注册失败 | 每次失败记录原因 |
| ERROR | 发送路径不符合要求、关闭后发送、缺少完成回调、提交或异步发送失败 | 各失败调用点分别限频，每 5 秒最多一条 |

限频窗口由同一调用点上的所有通道共享。正常数据包收发和暂停期间的预期丢包不打印。Socket 级接收错误由 `SharedUdpSocket::DispatchError` 统一记录，通道只转发给应用的错误回调。

### 10.4 对照回归测试

[CheckOrder](../../tests/socket_dispatch.cc#L163) 覆盖同级排序、负优先级、错误广播和回调中替换通道。它通过记录每次回调的字母顺序验证第 6 节的规则。

**回调重入**　[CheckChannelLifetime](../../tests/socket_dispatch.cc) 覆盖目标接收时销毁自身、回放第 17 包时关闭并释放剩余 15 包、回调中重新订阅、错误回调中销毁通道，以及批次末尾路径非法的情况。测试同时检查路由、ID、包数和字节数是否全部归还。

要观察真实 UDP 收发和跨 Socket 预算，再看 M2 测试。

| 测试入口 | 阅读时重点跟踪的变量和行为 |
|---|---|
| [MultiSocket](../../tests/m2.cc#L224) | 多个服务端共享预算，订阅集合维持处理器寿命，关闭事件单独保存 |
| [Channels](../../tests/m2.cc#L277) | 将共享包数上限设为 1，观察早到包计数、暂停接收、通道关闭和 ID 回收 |
| [Reordered](../../tests/m2.cc#L361) | 对照请求与响应的事务 ID，观察乱序返回时的匹配 |
| [Transactions](../../tests/m2.cc#L398) | 同优先级处理器的先后顺序、错误事务 ID、重传、取消订阅和反复关闭 |
| [Rectangle](../../tests/m2.cc#L488) | Linux 条件下通过四个本地端点验证 STUN 改变响应来源的场景 |

`Transactions` 中先注册观察者，再注册同优先级的拦截器。观察者计数后返回 `false`，拦截器对首个请求返回事务 ID 不匹配的响应并消费请求，第二次才放行。正常服务处理器优先级更低。

[`m2.cc:431–438`](../../tests/m2.cc#L431)

```cpp
Task Transactions(base::Executor& e, int count) {
  // 省略服务端初始化。观察者和拦截器都以优先级 200 注册，观察者更早。
  // 观察者只计数并返回 false。拦截器仅在首包时回送错误事务 ID，随后放行重传。
  // ...
  {
    // 正常的 STUN 服务与前两个处理器共用 server，接收拦截器放行的请求。
    StunServer service;
    CHECK(service.Start({server}).ok());
    // 客户端忽略事务 ID 不匹配的响应，超时后重传。第二次请求由正常服务响应。
    auto n = co_await DetectNatType(client, target, {1}, 10);
    // 本地测试中映射地址应等于客户端地址。仅凭当前结果无法判定映射行为，
    // attempts == 2 则验证了首发和一次重传都到达了拦截器。
    CHECK(n.mapped == client->local() &&
          n.mapping == MappingBehavior::Unknown && attempts == 2);
    // 观察者看到了首包和重传包。若拦截器先消费首包，计数就不会达到 2。
    CHECK(observed == 2);
    // 释放观察者订阅，保留服务器和其他处理器。
    observer.reset();
    // 改用目标列表重做探测。服务和拦截器仍然有效，观察者不应再次计数。
    std::vector<Address> targets{target};
    NatDetectionResult result =
        co_await DetectNatType(client, targets, {1}, 10);
    // 又完成了一轮探测，旧计数仍为 2，说明观察者已经退出。
    CHECK(observed == 2);
    // 同时检查第二轮确实得到一个有效结果，排除没有发起探测导致计数不变。
    CHECK(result.probe_results.size() == 1 && result.valid_target_count == 1);
    // ...
  }
  // ...
}
```

在已启用测试并完成构建的 CMake 构建目录中，可以单独执行 M2 用例。

```sh
# 在构建目录执行。-C Release 指定构建配置，-R 用首尾锚点精确选择 p2p_m2。
# --output-on-failure 在失败时显示测试程序输出，方便定位没有通过的断言。
ctest -C Release -R "^p2p_m2$" --output-on-failure
```

<a id="source"></a>

## 附录 A　按运行阶段查找源码

下表按打开、注册、分发和释放的顺序列出 [SharedUdpSocket](../../p2p/core/shared_udp_socket.h#L37) 的主要入口。`local()`、`SendBatch()` 和 `closed_event()` 直接在头文件中实现。

| 声明 | 实现 | 何时执行 |
|---|---|---|
| [私有构造函数](../../p2p/core/shared_udp_socket.h#L131) | [保存执行器和预算](../../p2p/core/shared_udp_socket.cc#L12) | `Open` 校验预算后创建包装对象时 |
| [Open](../../p2p/core/shared_udp_socket.h#L59) | [创建和绑定](../../p2p/core/shared_udp_socket.cc#L54) | 首次建立底层收包入口 |
| [RegisterPacketHandler](../../p2p/core/shared_udp_socket.h#L66) | [注册通用处理器](../../p2p/core/shared_udp_socket.cc#L124) | 新建 STUN 事务或其他通用订阅时 |
| [RegisterChannel](../../p2p/core/shared_udp_socket.h#L145) | [检查冲突并建立路由](../../p2p/core/shared_udp_socket.cc#L216) | 通道创建时 |
| [DispatchPackets](../../p2p/core/shared_udp_socket.h#L136) | [按包分发](../../p2p/core/shared_udp_socket.cc#L156) | 底层交付接收批次时 |
| [DispatchChannel](../../p2p/core/shared_udp_socket.h#L139) | [匹配业务通道](../../p2p/core/shared_udp_socket.cc#L247) | 轮到优先级为 0 的业务通道时 |
| [AddressPairHash::operator()](../../p2p/core/shared_udp_socket.h#L107) | [地址对哈希](../../p2p/core/shared_udp_socket.cc#L301) | 对地址对索引进行哈希操作时 |
| [DispatchError](../../p2p/core/shared_udp_socket.h#L142) | [通知错误](../../p2p/core/shared_udp_socket.cc#L276) | 底层报告接收错误时 |
| [UnregisterChannel](../../p2p/core/shared_udp_socket.h#L150) | [移除路由](../../p2p/core/shared_udp_socket.cc#L241) | 通道开始关闭时 |
| [~SharedUdpSocket](../../p2p/core/shared_udp_socket.h#L54) | [异步关闭](../../p2p/core/shared_udp_socket.cc#L20) | 最后一份强引用释放时 |

<a id="perf"></a>

## 附录 B　分发成本与历史基准

### B.1 当前实现的时间和空间成本

令 C 为当前 Socket 的通道数，H 为通用处理器注册记录数，包含尚未清掉的失效项。以下成本不包含应用回调和早到包复制。

| 操作 | 旧实现 | 当前实现 |
|---|---|---|
| 创建通道时检查端点冲突 | O(C) 遍历 | 平均 O(1) 查端点对 |
| 只有业务通道时定位目标端点 | 最坏遍历 C 个处理器 | 单端点直接比较，多端点平均 O(1) |
| 关闭时解除路由 | O(log C) 删除树节点 | 平均 O(1) 按地址对删除 |
| 注册通用处理器 | 复制包含通道的整个列表 | O(H)，仅在有快照时复制列表，普通情况复用容量 |
| 同时有通用处理器和业务通道 | 最坏检查 H + C 项 | 按哈希平均成本计算为 O(H + 1)，同级通用处理器可能多次触发端点查询 |
| 底层接收错误 | 线性通知 | 合并并排序，O((H + C) log(H + C)) |

这些哈希表在大量碰撞时可能退化到线性查找，扩容也有额外成本。每条路由保存一个地址对和一个处理器注册记录。错误通知保留原有顺序，额外排序只在错误路径发生。服务级 ID 集合也使用哈希表，自动选号若遇到连续占用的编号，仍需逐个跳过。

**复杂度和内存成本**　地址对查找平均为 O(1)。校验 N 个描述符最坏为 O(N)。缓存长度为 L 的载荷必须复制 O(L) 字节，元数据追加为摊销 O(1)。队列只在首次订阅前写入，回放时递增 `head`，无需移动后续元素。扩容会暂时增加内存用量，已读槽位保留到队列排空或关闭。关闭时更新配额只需 O(1)，释放 K 个队列元素仍需 O(K)。

### B.2 如何复现当前版本的基准？

[分发回归测试与基准](../../tests/socket_dispatch.cc) 直接回放 `ReceivedDatagram`。默认测试覆盖同批次增删订阅、同级顺序、错误广播、地址冲突、扩容后路由、不同对端隔离和地址对复用。加上 `--benchmark` 才会测量耗时。在启用了测试的 Windows 多配置 CMake 构建目录中执行以下命令。

```powershell
# 只构建分发测试及其依赖，使用 Release 避免把调试开销计入结果。
cmake --build . --config Release --target p2p_socket_dispatch
# 先单独运行分发回归测试。若失败，查看输出中的断言和日志，再分析性能。
ctest -C Release -R "^p2p_socket_dispatch$" --output-on-failure
# 独立运行 5 次。每次保留一份日志，便于按相同场景比较 5 次输出。
1..5 | ForEach-Object {
  .\tests\Release\p2p_socket_dispatch.exe --benchmark |
    Tee-Object -FilePath "dispatch-run-$_.log"
  # 若回调计数或投递次数校验失败，停止采样，避免使用不完整的结果。
  if ($LASTEXITCODE -ne 0) { throw "Benchmark failed" }
}
```

#### B.2.1 混合分发为什么要分两组测？

[BenchmarkMixed()](../../tests/socket_dispatch.cc#L382) 先注册通用处理器，再创建通道。每个通用回调只计数并返回 `false`，通道接收回调也只计数。这样可以保持两组的回调次数一致，观察第 6 章中通道检查位置带来的差异。

| 组别 | 以 8 个通用处理器为例 | 每包调用 DispatchChannel() 的次数 |
|---|---|---:|
| 无通用处理器 | 跳过列表快照，直接按地址对分发 | 1 |
| 全部为 100 | 8 个处理器先执行，循环后再检查通道 | 1 |
| 全部为 0 | 每个处理器前都检查一次，但通道注册得更晚，循环后还要补查 | 9 |

单通道时每次检查直接比较地址，多通道时才执行哈希查找。如果通道比某个零优先级处理器更早注册，或者有处理器提前认领了包，实际检查次数会减少。

输出中 `routes` 是业务通道数，`handlers` 是通用处理器数。`hit=1` 按固定步长 73 轮流访问已注册的对端，覆盖全部通道。`hit=0` 始终访问同一个未注册端口。每组先预热，计时结束后校验通用回调和通道投递总次数。通道创建、订阅及预热均在计时范围外。

#### B.2.2 本机 Windows Release 实测

下表单位为**纳秒/包**。每次运行对每个混合场景测量 7 轮，取单包耗时中位数 `median_ns`。表中再取 5 次独立运行的中位数。每轮回放次数为 `100000 / (1 + handlers / 4)`，按整数除法计算。无通用处理器时只测一组，优先级不适用。

| 通道数 | 通用处理器数 | 命中，优先级 100 | 命中，优先级 0 | 未命中，优先级 100 | 未命中，优先级 0 |
|---:|---:|---:|---:|---:|---:|
| 1 | 0 | 27.28 | 同左 | 12.53 | 同左 |
| 1 | 1 | 45.70 | 50.10 | 25.25 | 29.35 |
| 1 | 8 | 111.45 | 149.67 | 91.44 | 126.60 |
| 1 | 32 | 338.13 | 479.44 | 317.70 | 450.55 |
| 256 | 0 | 37.06 | 同左 | 10.85 | 同左 |
| 256 | 1 | 52.69 | 64.55 | 28.08 | 33.33 |
| 256 | 8 | 117.06 | 204.90 | 92.19 | 138.66 |
| 256 | 32 | 342.63 | 660.79 | 314.64 | 516.43 |

例如 256 条通道、8 个通用处理器命中时，两组相差约 **87.84 纳秒/包**。差值包括额外的地址查找、序号比较和分支判断。未命中组使用固定地址且不执行通道回调，适合在同一组内比较两种优先级。测试没有经过系统 UDP 收包，也没有执行 STUN 解码，无法据此直接推算应用 CPU 占用率。

#### B.2.3 是否值得调整数据结构？

[BenchmarkReferences()](../../tests/socket_dispatch.cc#L367) 单独测量订阅句柄上的引用计数操作。每轮执行 50 万次，采用相同的 7 轮、5 次中位数统计方式。局部强引用在每次操作结束时释放。

| 输出字段 | 单次操作 | 纳秒/次 |
|---|---|---:|
| `copy_ns` | 复制并释放一个有效的 `shared_ptr` | 7.63 |
| `lock_ns` | 成功提升一个 `weak_ptr` 并释放所得的强引用 | 10.52 |

这些数字用于估计同类操作的量级。混合分发的计时已包含实际快照和回调引用的开销，不能再把两项相加。

- **保留列表快照和弱引用。** 快照保证回调中注册新处理器时，正在遍历的列表仍然有效。逐项提升弱引用允许前面的回调取消后面的订阅。第 6.6 节展示了两者如何配合。
- **暂缓缓存通道路由。** 当前 [STUN 事务](../../p2p/stun/stun.cc#L43) 和 [STUN 服务端](../../p2p/stun/stun_server.cc#L235) 都使用优先级 100，不会触发同级处理器前的重复查找。若未来有多个长期活跃的零优先级处理器，可用上表场景复测。优化时要保留回调中关闭、替换通道的语义，避免跨回调持有可能失效的哈希表迭代器。

### B.3 历史记录 · 地址查找优化

**历史数据**　以下两组表格记录早期双索引版本，包含当时支持的共享端点场景。当前版本已移除该场景，以下数值不能用于判断当前版本性能。旧基准每个规模重复 5 轮取单包耗时中位数，新旧程序交替运行各 7 次再取中位数。不同端点场景固定命中最后注册的通道。

| 通道数 | 不同端点，优化前 → 后（纳秒/包） | 共享端点，优化前 → 后（纳秒/包） |
|---:|---:|---:|
| 1 | 43.07 → 37.91 | 65.02 → 60.27 |
| 16 | 329.04 → 41.20 | 66.11 → 60.52 |
| 256 | 4,978.40 → 41.20 | 67.14 → 61.28 |
| 1,024 | 20,117.20 → 42.80 | 68.21 → 60.40 |

1,024 个不同端点的批量创建耗时中位数从 19,955 微秒降至 621 微秒。用 Windows `GetProcessTimes` 统计整套基准每次运行的用户态与内核态 CPU 时间之和，中位数从 875 毫秒降至约 172 毫秒，降幅约 80%。这是固定回放工作量下整个基准进程的 CPU 用时，包含建通道及释放等操作。真实应用的 CPU 占用率还受流量分布、系统调用和业务回调影响。

### B.4 历史记录 · 通道发送与早到包优化

本轮基线已包含附录 B.3的双索引。新旧程序使用同一份扩展后的 `--benchmark`，在本机 Windows Release 环境交替运行各 7 次，表中列出每包耗时的中位数。收包场景仍按附录 B.3每轮取 5 次测量的中位数。

| 场景 | 优化前（纳秒/包） | 优化后（纳秒/包） | 减少的操作 |
|---|---:|---:|---|
| 独占地址，1 个通道 | 42.60 | 29.84 | 少一次弱引用提升和一层活动计数 |
| 独占地址，1,024 个通道 | 44.20 | 36.80 | 地址索引命中后直接交付 |
| 分类命中自身，1 个通道 | 64.78 | 31.36 | 跳过 ID 查表和二次投递 |
| 分类命中末尾，1,024 个通道 | 63.76 | 44.49 | 避免复制目标回调 |
| 发送路径校验，每批 1 包 | 10.74 | 4.89 | 缓存源地址要求 |
| 发送路径校验，每批 64 包 | 4.76 | 2.58 | 省去逐包读取并比较绑定地址 |
| 早到包入队与回放 | 199.71 | 138.10 | 按需成倍扩容，移动游标取包 |

发送测试每种批量校验 200 万个描述符，不提交到底层网络。早到包测试重复创建和销毁通道 2,000 次，每次缓存并回放 64 个 256 字节的数据报，包含通道创建、订阅和释放成本。整套基准的进程 CPU 时间中位数从 250 毫秒降至 156.25 毫秒，下降 37.5%。两节工作量不同，不能跨表直接比较 CPU 时间。

---

**读完自测**　两个请求共用一个端口，第一位处理器返回 false 后谁继续检查？

上篇 [000 打洞原理](000-stun_and_udp_hole_punching_cn.md) · [源码学习目录](README.md) · 下篇 [002 STUN Binding](002-stun_cn.md)
