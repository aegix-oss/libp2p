# SharedUdpSocket 源码与原理分析

同一个 UDP 端口上有两笔并发的 STUN 请求，另有一个业务通道正在收包。第二笔请求的响应先到，紧接着又来一份业务数据。谁先看到这两份包？如果 STUN 回调执行期间事务结束、订阅被释放，下一份包还能正常分发吗？

`SharedUdpSocket` 用一个底层接收入口解决这个问题。**底层只启动一次接收，上层按需注册处理器。每份通过元数据检查的数据报按优先级依次交给处理器，遇到第一个返回 `true` 的处理器就停止。** 业务通道还可以在自己的首次接收回调安装前，暂存已经匹配到本通道的数据。

本文按一次 Socket 的生命周期阅读当前实现。代码摘自仓库，中文注释用于解释关键语句，片段旁的链接可跳到原文件。示例地址和处理器名称用于推演。

| 阅读顺序 | 源码入口 | 关注的问题 |
|---|---|---|
| 1 | [类型与成员](../../p2p/core/shared_udp_socket.h#L36) | 哪些对象共享，谁负责释放？ |
| 2 | [PendingBudget](../../p2p/core/shared_udp_socket.h#L17) | 哪些包占额度，哪些通道占 ID？ |
| 3–4 | [Open 与 StartReceive](../../p2p/core/shared_udp_socket.cc#L55) | 如何绑定端口、识别本地目的地址并接收批次？ |
| 5–6 | [RegisterPacketHandler](../../p2p/core/shared_udp_socket.cc#L124) 与 [DispatchPackets](../../p2p/core/shared_udp_socket.cc#L155) | 如何排序、取消订阅并处理回调重入？ |
| 7–8 | [STUN 事务](../../p2p/stun/stun.cc#L66) 与 [业务通道](../../p2p/core/transport_channel.cc#L34) | 同一批包怎样到达不同消费者？发送时谁持有数据？ |
| 9–10 | [析构函数](../../p2p/core/shared_udp_socket.cc#L21) 与 [M2 测试](../../tests/m2.cc#L224) | 怎样确认关闭完成，如何验证边界情况？ |

### 源码顺序与运行顺序

[头文件](../../p2p/core/shared_udp_socket.h#L38) 先声明私有构造函数，公共成员函数从析构函数开始，再列出三个私有分发函数，随后定义私有类型，最后集中列出[成员变量](../../p2p/core/shared_udp_socket.h#L161)。下表按声明顺序列出在 `.cc` 中单独实现的函数。`local()`、`SendBatch()`、`closed_event()` 等直接在头文件中实现。

| 声明 | 实现 | 何时执行 |
|---|---|---|
| [私有构造函数](../../p2p/core/shared_udp_socket.h#L41) | [保存执行器和预算](../../p2p/core/shared_udp_socket.cc#L13) | `Open` 校验预算后创建包装对象时 |
| [~SharedUdpSocket](../../p2p/core/shared_udp_socket.h#L69) | [异步关闭](../../p2p/core/shared_udp_socket.cc#L21) | 最后一份强引用释放时 |
| [Open](../../p2p/core/shared_udp_socket.h#L74) | [创建和绑定](../../p2p/core/shared_udp_socket.cc#L55) | 首次建立底层收包入口 |
| [RegisterPacketHandler](../../p2p/core/shared_udp_socket.h#L81) | [注册通用处理器](../../p2p/core/shared_udp_socket.cc#L124) | 新建 STUN 事务或其他通用订阅时 |
| [DispatchPackets](../../p2p/core/shared_udp_socket.h#L111) | [按包分发](../../p2p/core/shared_udp_socket.cc#L155) | 底层交付接收批次时 |
| [DispatchChannel](../../p2p/core/shared_udp_socket.h#L114) | [匹配业务通道](../../p2p/core/shared_udp_socket.cc#L216) | 轮到优先级为 0 的业务通道时 |
| [DispatchError](../../p2p/core/shared_udp_socket.h#L117) | [通知错误](../../p2p/core/shared_udp_socket.cc#L247) | 底层报告接收错误时 |
| [AddressPairHash::operator()](../../p2p/core/shared_udp_socket.h#L132) | [地址对哈希](../../p2p/core/shared_udp_socket.cc#L271) | 对地址对索引进行哈希操作时 |

读源码时可以按表逐项查找。跟踪一次运行时，先看 `Open` 安装的两个回调，再沿实际事件进入相应分支。构造函数和析构函数在 `.cc` 顶部相邻，便于对照资源的获取和释放。运行时由 `Open` 调用构造函数，最后一份强引用释放时才执行析构函数。

```text
Open → Bind → StartReceive → 返回共享 Socket
    ├── 注册 STUN 事务 → RegisterPacketHandler → 通用处理器列表
    ├── 创建业务通道 → TransportChannel::Create → 地址对索引和 ID 索引
    ├── 收到数据 → DispatchPackets → 按优先级处理，必要时调用 DispatchChannel
    ├── 收到错误 → DispatchError → 合并两类订阅，按顺序通知
    └── 最后一个持有者释放 → 析构 → Close → WaitClosed 回调 → 触发关闭事件
```

## 1. 共享的是哪一层？

假设本地绑定 `0.0.0.0:5000`。两笔 STUN 事务和业务通道复用同一个底层 `base::UdpSocket`，因此共享绑定端口和发送队列。固定本地端口便于比较不同目的地看到的公网映射，公网端口是否复用仍取决于 NAT 行为。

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

图中展示两笔优先级为 100 的 STUN 事务和一个优先级为 0 的业务通道。若两笔事务都未认领数据报，`DispatchPackets` 会调用 `DispatchChannel` 按地址对查找通道。事务结束后，业务通道仍可继续使用同一个 Socket。

通用处理器使用有序数组，业务通道使用地址对和 ID 两个索引。两类注册共用递增序号，因此可以还原同优先级的先后顺序。

```text
SharedUdpSocket
├── socket_ ──────────► base::UdpSocket（绑定一个本地端口）
├── budget_ ──────────► PendingBudget（可与其他 Socket 共享）
├── packet_handlers_ ─► 通用处理器
│   ├── A (100) ─────► 预期来源 + STUN 事务 ID A
│   └── B (100) ─────► 预期来源 + STUN 事务 ID B
├── channels_by_pair_ ► 按本地和远端地址查找
│   ├── 端点对 C ─────► 通道 C (0)
│   └── 端点对 D ─────► 通道 D (0)
├── channel_entries_ ─► 按 ChannelId 定位上述通道节点
└── closed_event_ ────► 底层 Socket 销毁后触发的事件
```

### 1.1 三个容易混淆的操作

| 操作 | 作用范围 | 执行时机 |
|---|---|---|
| `base::UdpSocket::StartReceive` | 整个底层 Socket | `Open` 内安装一次批量收包和错误回调 |
| `SharedUdpSocket::RegisterPacketHandler` | 一项通用订阅 | STUN 事务和服务端按需注册，业务通道由 `Create` 写入独立索引 |
| `TransportChannel::StartReceive` | 一个业务通道 | 上层准备好接收业务数据时安装回调，并交付该通道的早到包 |

这三个操作之间有两个时间窗口。Socket 已经打开但尚无匹配的处理器时，数据包会被丢弃。通道已经创建并注册处理器、应用还没开始接收时，匹配的包才有机会进入通道缓存。`PendingBudget` 只参与后一个窗口。

### 1.2 沿着成员看所有权

| 成员或句柄 | 持有关系 | 设计后果 |
|---|---|---|
| `SharedUdpSocket::Ptr` | 多个调用方共享包装对象 | 最后一个强引用释放时才进入析构 |
| `socket_` | `unique_ptr` 独占底层 Socket | 析构时把所有权移交给关闭回调 |
| `executor_` | 借用所属 Executor | 创建、操作和最后释放都在所属线程进行，Executor 必须活到异步关闭完成 |
| `local_` | 保存绑定后查询到的本地地址 | 端口已经确定，IP 仍可能是通配地址 |
| `budget_` | 多个 Socket 可共享同一份配额及 ID 集合 | 同一个对象才构成同一统计范围 |
| `packet_handlers_` | 强持有列表，列表弱引用各注册项 | 遍历期间列表可以保持有效，处理器可以独立退出 |
| `Subscription` | 强持有一个不可修改的注册项 | 调用方保存句柄即可维持订阅 |
| `channels_by_pair_` | 每个端点对拥有一条有序的通道链表 | 一次匹配定位一个端点对，只有首个节点执行分类 |
| `channel_entries_` | ID 对应的链表迭代器 | 分类器选出的通道还要通过本地、远端和分类器身份检查 |
| `closed_event_` | 可由等待方和关闭回调共同持有 | 包装对象析构后仍能发出关闭完成通知 |

这些成员对应三个不同的生命周期。订阅决定谁能处理包，Socket 引用决定底层 Socket 资源何时开始关闭，关闭事件告诉调用方何时可以结束等待。保存事件本身不会延长 Socket 的生命。

### 1.3 TransportChannel::Context 为什么需要独立的生命周期？

业务方通过 `unique_ptr<TransportChannel>` 独占通道句柄。句柄内部的 [Context](../../p2p/core/transport_channel.h#L81) 保存这一个通道的地址、选项、订阅、接收回调、早到包队列、活动计数和关闭事件。多个通道可以持有同一个 `SharedUdpSocket`，每个通道都有自己的 `Context`。

```text
业务方 → 独占 TransportChannel → context_ ──┐
已受理发送的完成回调 ──────── 强引用 ────────┼─► Context ──► SharedUdpSocket
等待通道关闭的协程 ────────── 强引用 ────────┘      ▲
Socket 中的通道处理器 ────────────────── 弱引用 ────┘
```

例如，应用提交发送后立即释放句柄。[析构函数](../../p2p/core/transport_channel.cc#L27) 会请求关闭通道，移除接收订阅和索引，但发送回调仍持有上下文。回调结束时 `Guard` 归还活动计数，最后一个操作退出后，`Finish` 才释放通道 ID 和 Socket 引用并触发 `done`。这样既允许应用在回调内关闭通道，又避免在回调结束前复用同一个 ID。

需要确认通道完成关闭时，在释放句柄前执行 `co_await channel->async_close()`。[async_close](../../p2p/core/transport_channel.cc#L228) 将 `context_` 按值传给 [Context::Wait](../../p2p/core/transport_channel.cc#L295)，协程请求关闭并等待本通道的 `done`。如果其他通道仍然持有 Socket，底层接收入口继续工作。底层释放完成由第 9 节的 `closed_event()` 单独通知。

## 2. PendingBudget 如何约束早到包？

### 2.1 配额、当前用量和通道 ID

[PendingBudget 的定义](../../p2p/core/shared_udp_socket.h#L17) 把八个字段放在同一个服务级对象里。先区分上限和用量，再看数据实际存在哪里。

| 字段 | 默认值 | 作用 |
|---|---:|---|
| `channel_bytes` | 65,536 字节 | 单个通道最多保留 64 KiB 有效载荷 |
| `channel_packets` | 64 | 单个通道最多排队 64 份数据报 |
| `total_bytes` | 4,194,304 字节 | 全部共享通道累计最多保留 4 MiB 有效载荷 |
| `total_packets` | 4,096 | 全部共享通道的排队包数上限 |
| `bytes` | 0 | 当前共享队列中的有效载荷字节总数 |
| `packets` | 0 | 当前共享队列中的数据报总数，含零长度包 |
| `ids` | 空集合 | 所有仍被占用的通道 ID，包括正在收尾的通道 |
| `next` | 1 | 下次自动分配 ID 的起始候选值 |

同一服务下的 Socket 应传入同一个 `std::shared_ptr<PendingBudget>`。若分别调用 `make_shared`，它们即便运行在同一个 Executor 上也独立计数。`Open` 只检查指针非空。纯 STUN 探测也要提供该对象，但 STUN 事务的响应和超时等待不会占用早到包配额。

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

正常交付时逐包归还额度，关闭时一次归还所有未读包占用的额度。

### 2.2 一份包在什么条件下入队？

先看一份业务数据早于接收回调到达的情况。右侧通道已注册到共享 Socket，应用层还在准备接收。

```text
对端 A                   本端 B 的业务通道                 本端应用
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

数据实际保存在 [TransportChannel::Context](../../p2p/core/transport_channel.h#L81) 的 `queue` 中。下面的代码位于 `Deliver`，执行到这里时，端点匹配与通道选择已经完成。

[`transport_channel.cc:338–372`](../../p2p/core/transport_channel.cc#L338)

```cpp
bool TransportChannel::Context::Deliver(const base::ReceivedDatagram& d) {
  // 先保留回调对象，应用可在接收期间取消订阅。
  if (auto c = callbacks) {
    // 进入应用回调前登记活动操作，阻止关闭流程提前释放 ID。
    Guard g(*this);
    c->receive(base::ReceiveBatch({&d, 1}));
  } else if (!started && !closing) {
    auto& b = *io->budget_;
    auto n = d.payload.size();
    // 检查通道和服务的包数、字节数四项额度。
    if (queue.size() < b.channel_packets && b.packets < b.total_packets &&
        bytes + n <= b.channel_bytes && b.bytes + n <= b.total_bytes) {
      // 仅在容量不足时增长，第一次最多预留 4 个位置。
      if (queue.size() == queue.capacity()) {
        const size_t capacity = queue.empty() ? 4 : queue.size() * 2;
        queue.reserve(std::min(capacity, b.channel_packets));
      }
      // 复制借用的载荷。原视图在底层批次结束后失效。
      queue.push_back({d, {d.payload.begin(), d.payload.end()}});
      queue.back().packet.payload = {};
      // 入队成功后再记账。
      bytes += n;
      b.bytes += n;
      ++b.packets;
    } else {
      // 超限只丢当前包，连续丢包时限频告警。
      BASE_LOG_EVERY_N_SEC(Warning, 5,
                           "TransportChannel early packet dropped: id={}, "
                           "size={}, channel_packets={}, channel_bytes={}, "
                           "total_packets={}, total_bytes={}",
                           opts.id.value, n, queue.size(), bytes, b.packets,
                           b.bytes);
    }
  }
  return true;
}
```

包数使用 `<`，因为正在判断已有队列能否再加一个包。字节数使用 `<=`，因为表达式已经加上新包的长度。两类上限各有作用。即使零长度 UDP 包不增加 `bytes`，仍会占一个队列元素。字节上限仅统计载荷，不包含容器、地址元数据和分配器开销。

### 2.3 用两个 Socket 推演额度归还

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

[`transport_channel.cc:246–259`](../../p2p/core/transport_channel.cc#L246)

```cpp
TransportChannel::Context::Early TransportChannel::Context::Pop() {
  // 先把当前包的所有权移出队列，再前进游标。
  auto item = std::move(queue[head++]);
  // 取完最后一个包后释放元数据容量。
  if (head == queue.size()) {
    std::vector<Early>().swap(queue);
    head = 0;
  }
  // 进入用户回调前归还额度，回调中关闭只需处理剩余部分。
  auto& b = *io->budget_;
  bytes -= item.bytes.size();
  b.bytes -= item.bytes.size();
  --b.packets;
  return item;
}
```

[通道首次 StartReceive](../../p2p/core/transport_channel.cc#L140) 把 `started` 设为 `true`，按先进先出顺序调用 `Pop`，再用 `item.packet.payload = item.bytes` 重建视图。应用的回调可能在 `StartReceive` 返回前就被调用。之后显式 `StopReceive` 只清除回调，暂停期间的新包不会再次入队。

### 2.4 为什么 ID 也放在共享预算里？

[创建通道](../../p2p/core/transport_channel.cc#L73) 时，同一服务的不同 Socket 需要避免重复使用同一个通道 ID。

[`transport_channel.cc:73–83`](../../p2p/core/transport_channel.cc#L73)

```cpp
  auto& b = *io->budget_;
  // 未指定 ID 时，从共享的下一个候选值开始尝试。
  if (!opts.id) {
    // 跳过零，直接尝试插入，成功时已完成占用。
    while (!b.next || !b.ids.insert(b.next).second) {
      ++b.next;
    }
    opts.id.value = b.next++;
  } else if (!b.ids.insert(opts.id.value).second) {
    // 显式 ID 冲突时拒绝创建，不自动换号。
    LOGE("TransportChannel duplicate id={}", opts.id.value);
    return base::InvalidArgumentError("duplicate id");
  }
  auto s = std::make_shared<Context>();
```

[Context::Close](../../p2p/core/transport_channel.cc#L263) 立即清空应用回调、移除本 Socket 的两处通道索引记录并清空队列。但 [Finish](../../p2p/core/transport_channel.cc#L234) 要等到 `closing && !active && io` 才会删除共享集合里的 ID、释放 Socket 引用并触发通道自己的 `done`。因此，旧通道已经停止接收时，尚未结束的发送和回调仍可以阻止新通道过早复用这个 ID。

## 3. SharedUdpSocket::Open 怎样建立接收入口？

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

### 3.1 从调用方看输入和返回值

[`main.cc:134–139`](../../examples/nat_detect/main.cc#L134)

```cpp
  // 使用 IPv4 通配地址，端口 0 让系统自动分配本地端口。
  auto io = SharedUdpSocket::Open(e, {base::IpAddress::Any4(), 0}, {},
                                  std::make_shared<PendingBudget>());
  // Open 已经在失败位置记录错误，示例退出时不重复打印。
  if (!io.ok()) {
    e.Stop();
    co_return;
  }
```

`e` 决定 I/O 回调在哪个 Executor 上运行。第三个参数 `{}` 使用默认 `base::SocketOptions`。示例只给主探测 Socket 创建一份预算。若需要一组 Socket 共享用量，应在调用前创建预算，再把同一个指针分别传给每次 `Open`。

### 3.2 先创建包装对象，再打开并绑定底层 Socket

[`shared_udp_socket.cc:55–86`](../../p2p/core/shared_udp_socket.cc#L55)

```cpp
base::StatusOr<SharedUdpSocket::Ptr> SharedUdpSocket::Open(
    base::Executor& e,
    base::SocketAddress addr,
    const base::SocketOptions& opts,
    std::shared_ptr<PendingBudget> budget) {
  // 缺少共享状态时立即失败，此时尚未申请底层 Socket。
  if (!budget) {
    LOGE("SharedUdpSocket::Open rejected: missing service budget");
    return base::InvalidArgumentError("missing service budget");
  }
  // 先建立包装对象的强引用，稍后才能向接收回调传递弱引用。
  Ptr s(new SharedUdpSocket(e, std::move(budget)));
  // 这里只打开底层 UDP Socket，地址绑定在下一步进行。
  auto udp = base::UdpSocket::Open(e, opts);
  if (!udp.ok()) {
    LOGE("SharedUdpSocket open failed: {}", udp.status().ToString());
    return udp.status();
  }
  // 将底层对象的唯一所有权移入包装对象，后续失败由析构路径收尾。
  s->socket_ = std::move(*udp);
  // 绑定调用方指定的地址，端口 0 在此时由系统分配。
  auto status = s->socket_->Bind(addr);
  if (!status.ok()) {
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
  s->local_ = *local;
```

这里有两种不同的指针。`Ptr s` 允许多个模块共同使用包装对象。`s->socket_` 则独占底层对象，保证所有模块经过同一个接收入口。即使后面某一步失败，也只有一个所有者负责发起底层关闭。

### 3.3 通配绑定为什么依赖目的地址元数据？

[`shared_udp_socket.cc:88–95`](../../p2p/core/shared_udp_socket.cc#L88)

```cpp
  // IPv4 和 IPv6 的通配绑定都可能从多个本地 IP 接收数据。
  if ((addr.host() == base::IpAddress::Any4() ||
       addr.host() == base::IpAddress::Any6()) &&
      // 若底层不能提供每份包的目的地址，后续无法可靠区分本地路径。
      !s->socket_->capabilities().receive_destination) {
    LOGE("SharedUdpSocket cannot receive destination metadata for {}",
         s->local_.ToString());
    return base::FailedPreconditionError(
        "wildcard requires packet destination");
  }
```

例如机器上同时有 Wi-Fi 和有线网卡。两个包可以来自相同的对端，目的端口也相同，只有目的 IP 不同。

| 数据报 | `local()` 返回的绑定地址 | `d.info.local_address` | `d.peer` |
|---|---|---|---|
| 第一份 | `0.0.0.0:5000` | `192.168.1.10:5000` | `203.0.113.8:42000` |
| 第二份 | `0.0.0.0:5000` | `10.0.0.20:5000` | `203.0.113.8:42000` |

如果只看 `local()` 和 `peer`，两份包无法区分。业务通道需要具体的本地目的地址才能匹配路径，STUN 事务也要记录响应实际到达了哪个本地端点。这里先检查能力，第 6 节还会逐包检查元数据是否真的存在。

### 3.4 失败后谁负责清理？

| 失败点 | 返回给调用方的结果 | 内部资源如何处理 |
|---|---|---|
| `budget` 为空 | `InvalidArgument` | 尚未创建包装对象 |
| 底层 `UdpSocket::Open` 失败 | 原始错误状态 | 包装对象没有接管底层 Socket，析构直接返回 |
| `Bind` 或 `LocalAddress` 失败 | 原始错误状态 | 局部变量 `s` 离开作用域，进入异步关闭流程 |
| 通配绑定缺少目的地址能力 | `FailedPrecondition` | 同样由析构函数发起关闭 |
| `StartReceive` 失败 | 底层接收启动错误 | 不向调用方交付一个无法收包的 Socket，内部发起关闭 |

后几种路径中，`Open` 返回错误时，底层异步清理可能还在进行。调用方没有拿到成功对象，也就无法通过它获取 `closed_event()`。阅读错误路径时要区分函数返回错误和底层释放完成这两个时间点。

## 4. StartReceive 怎样把底层回调接到上层？

绑定成功后，`Open` 的最后一步是给底层安装两个回调。注册成功后，即使还没有任何业务处理器，底层接收入口也已经建立。

[`shared_udp_socket.cc:98–119`](../../p2p/core/shared_udp_socket.cc#L98)

```cpp
  // 底层回调只保留弱引用，避免与包装对象形成强引用环。
  std::weak_ptr<SharedUdpSocket> weak = s;
  status = s->socket_->StartReceive(
      [weak](base::ReceiveBatch b) {
        // 临时强引用保证包装对象在整个批次的回调期间有效。
        if (auto p = weak.lock()) {
          p->DispatchPackets(b);
        }
      },
      [weak](base::Status err) {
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

### 4.1 为什么不能直接捕获 s？

如果使用 `[s]`，包装对象拥有底层 Socket，底层 Socket 保存接收回调，接收回调又强持有包装对象。外部释放所有引用后，这个环仍能维持自身，导致析构无法开始。

```text
SharedUdpSocket ──独占──► base::UdpSocket ──保存──► 接收回调
       ▲                                            │
       └────────────── weak_ptr，不增加强引用计数 ────┘
```

`weak.lock()` 成功时，本次回调获得临时强引用。若处理器在分发过程中释放了外部最后一个句柄，`p` 仍会保护当前批次。若包装对象已经开始析构，后续回调无法再提升弱引用，就会直接返回。

### 4.2 数据与错误使用不同的分发规则

普通数据报按优先级匹配，遇到首个消费者就停止。[DispatchError](../../p2p/core/shared_udp_socket.cc#L247) 收到的是 Socket 级错误，需要通知所有有效订阅。它把通用处理器和各通道注册项合并成临时快照，按优先级降序、同级注册序号升序排列。逐项提升弱引用后，仅调用仍然存在的 `error_handler`。这种排序只发生在错误路径上。

[`shared_udp_socket.cc:247–267`](../../p2p/core/shared_udp_socket.cc#L247)

```cpp
void SharedUdpSocket::DispatchError(base::Status err) {
  LOGE("SharedUdpSocket receive failed: port={}, error={}", local_.port(),
       err.ToString());
  // 复制通用处理器槽位，在临时数组中加入所有通道的槽位。
  auto snapshot = *packet_handlers_;
  snapshot.reserve(snapshot.size() + channel_entries_.size());
  // 错误影响整个 Socket，同一地址对中的每个通道都要参与。
  for (const auto& [id, it] : channel_entries_) {
    snapshot.push_back(it->handler_slot);
  }
  // 哈希表遍历顺序没有业务含义，用优先级和注册序号恢复通知顺序。
  std::sort(snapshot.begin(), snapshot.end(), [](const auto& a, const auto& b) {
    return a.priority != b.priority ? a.priority > b.priority
                                    : a.order < b.order;
  });
  for (const auto& r : snapshot) {
    // 前面的回调可能关闭后面的通道，因此到调用前才提升弱引用。
    if (auto entry = r.entry.lock(); entry && entry->error_handler) {
      entry->error_handler(err);
    }
  }
}
```

假设同一地址对有视频和音频两个通道。一份正常数据报只需要队首执行分类，再由目标通道接收。若底层接收失败，视频和音频都会得到通知，前提是轮到各自回调时订阅仍有效。两条路径都允许回调关闭通道。错误路径先复制槽位，数据路径则在进入回调前锁定所需的注册项。

以 STUN 为例，[错误回调](../../p2p/stun/stun.cc#L89) 将本事务的 `failed` 置为真，再触发 `ready`，让协程结束等待。即使有多笔事务共享 Socket，每笔仍有自己的等待状态。

### 4.3 接收缓冲区能用多久？

底层批次中的 `payload` 是借用的字节视图。同步读取、解码和比较可以直接使用。若要跨过接收回调保存原始数据，必须在返回前复制载荷。仅复制 `ReceivedDatagram` 描述符仍然会引用原缓冲区。第 2 节的早到包队列先复制载荷、再清除旧视图，正是为了满足这个约束。

## 5. RegisterPacketHandler 如何保持优先级和订阅生命周期？

### 5.1 一次注册产生什么？

[`shared_udp_socket.h:54–65`](../../p2p/core/shared_udp_socket.h#L54)

```cpp
  struct PacketHandlerEntry {
    int priority;
    PacketHandler handler;
    ReceiveErrorHandler error_handler;
  };

  // 句柄是注册项的强引用，复制句柄会延长订阅寿命。
  using Subscription = std::shared_ptr<const PacketHandlerEntry>;
```

[两个回调类型](../../p2p/core/shared_udp_socket.h#L47) 分别是 `bool(const base::ReceivedDatagram&)` 和 `void(base::Status)`。注册接口直接保存传入的 `handler`，分发时也直接调用它。调用方须提供可调用的数据回调，只有错误回调可以省略。

#### PacketHandlerEntry 和 PacketHandlerSlot 分别保存什么？

`PacketHandlerEntry` 保存数据和错误回调。`PacketHandlerSlot` 保存对注册项的弱引用、优先级和注册序号，用于合并通用处理器和业务通道的执行顺序。

[`shared_udp_socket.h:136–145`](../../p2p/core/shared_udp_socket.h#L136)

```cpp
  struct PacketHandlerSlot {
    // 优先级决定先检查哪类处理器，业务通道固定为 0。
    int priority;
    // 两类处理器共用递增序号，保证同级顺序并排除收包时新建的订阅。
    uint64_t order;
    // 弱引用不延长回调寿命，执行前须先尝试 lock()。
    std::weak_ptr<const PacketHandlerEntry> entry;
  };
  // 通用处理器使用有序数组，收包时按优先级依次检查。
  using PacketHandlerList = std::vector<PacketHandlerSlot>;
```

例如观察者 A、业务通道 C、观察者 B 都取优先级 0，按顺序获得序号 10、11、12。通用列表只有 A、B，C 的槽位保存在 `ChannelEntry::handler_slot`。分发时比较序号即可按 A、C、B 的顺序尝试，任何一项消费数据报后就停止。槽位单独保留优先级，排序时无需逐项提升弱引用。

### 5.2 逐行看注册过程

[`shared_udp_socket.cc:124–151`](../../p2p/core/shared_udp_socket.cc#L124)

```cpp
SharedUdpSocket::Subscription SharedUdpSocket::RegisterPacketHandler(
    int priority,
    PacketHandler handler,
    ReceiveErrorHandler error_handler) {
  // 将两个回调交给订阅句柄持有。
  auto entry = std::make_shared<PacketHandlerEntry>(PacketHandlerEntry{
      priority, std::move(handler), std::move(error_handler)});
  // 当旧列表正在被遍历时创建副本，保证当前包的快照不变。
  if (packet_handlers_.use_count() > 1) {
    auto next = std::make_shared<PacketHandlerList>();
    // 为现有项和新增项预留空间，避免复制时多次扩容。
    next->reserve(packet_handlers_->size() + 1);
    // 只复制有效的弱引用和排序信息。
    std::copy_if(packet_handlers_->begin(), packet_handlers_->end(),
                 std::back_inserter(*next),
                 [](const auto& r) { return !r.entry.expired(); });
    packet_handlers_ = std::move(next);
  } else {
    // 没有活动快照时直接清除过期项，复用已有容量。
    std::erase_if(*packet_handlers_,
                  [](const auto& r) { return r.entry.expired(); });
  }
  auto& handlers = *packet_handlers_;
  // 按优先级降序找插入位置，跳过所有同级项。
  auto pos =
      std::upper_bound(handlers.begin(), handlers.end(), priority,
                       [](int p, const auto& r) { return p > r.priority; });
  // 写入与通道共享的注册序号，返回值负责维持订阅。
  handlers.insert(pos, PacketHandlerSlot{priority, next_order_++, entry});
  return entry;
}
```

```text
RegisterPacketHandler → 创建 entry
    ├── 已有分发快照 → 预留空间 → 复制仍有效的注册项
    └── 列表可独占   → 原地清理过期槽位
                         ↓
        upper_bound 找到首个更低优先级的位置
                         ↓
        插入 PacketHandlerSlot → 返回 Subscription
```

### 5.3 为什么相同优先级能保持注册顺序？

假设通用处理器列表依次是 A(100)、B(50)、C(0)。比较器 `p > r.priority` 按降序查找，`upper_bound` 找到排在全部同级项之后的插入点。D(50) 会跳过 B(50)，插到 C(0) 前面。查找位置只需对数次比较，但清理失效项和移动数组元素仍可能需要线性时间。

把两种优先级放在一起比较，注意 D 与 B 的相对位置。

```text
原列表          A(100) ──► B(50) ──► C(0)
注册 D(80) 后   A(100) ──► D(80) ──► B(50) ──► C(0)
注册 D(50) 后   A(100) ──► B(50) ──► D(50) ──► C(0)
```

后两行各自从原列表开始，分别表示插到首个低优先级项之前、排在已有同级项之后。

### 5.4 为什么返回值必须保存？

```cpp
// 示例。保留句柄，使后续收到的数据包能找到这个处理器。
auto subscription = io->RegisterPacketHandler(100, handler);

// 两个句柄指向同一个注册项，处理器只会被注册一次。
auto copy = subscription;
subscription.reset();

// 释放最后一个外部句柄。若该回调正在执行，临时强引用仍会保护它。
copy.reset();
```

若调用方直接写 `io->RegisterPacketHandler(100, handler);`，返回的临时句柄会在语句结束时销毁。列表只有弱引用，后续收包时就无法再取得这个处理器。反过来，若拥有句柄的对象又被自己的回调强捕获，也可能形成循环引用。[业务通道注册时](../../p2p/core/transport_channel.cc#L93) 将处理器放在 `Context` 内，Socket 只保存指向这些成员的弱引用。具体所有权见第 7.3 节。

```text
调用方 subscription ──强引用──┐
调用方 copy ──────────强引用──┼──► PacketHandlerEntry
列表中的一项 ─────────弱引用──┘      ├── priority
                                    ├── handler
                                    └── error_handler

subscription.reset() → copy 仍持有注册项 → 订阅继续有效
copy.reset()         → 若已无其他强引用 → 注册项销毁
遍历到失效项          → entry.lock() 失败 → 跳过该槽位
安全清理时            → 移除失效项，复用列表容量
```

### 5.5 更换列表和释放句柄有什么区别？

释放句柄不会主动扫描数组。若注册时正有分发快照，复制的是注册信息及弱引用，回调对象仍然共享。最后一个强引用消失后，旧快照中的弱引用同样会失效。注册时会清理过期项。收包时若遇到过期项，在遍历结束且没有外层快照使用同一列表的情况下，也会顺手清理，避免 STUN 事务结束后每份业务包都重复扫描旧槽位。

**快照固定的是候选项及其顺序，执行到每个候选项时仍要检查它是否存活。** 这个区别直接决定了回调内部增删订阅时下一步发生什么。

## 6. DispatchPackets 如何逐包分发？

[`shared_udp_socket.cc:155–212`](../../p2p/core/shared_udp_socket.cc#L155)

```cpp
void SharedUdpSocket::DispatchPackets(base::ReceiveBatch b) {
  for (auto& d : b.packets()) {
    // 丢弃载荷或控制信息不完整、缺少本地目的地址的数据报。
    if (d.payload_truncated || d.control_truncated || !d.info.local_address) {
      // 同一日志调用点在 5 秒内最多告警一次，不打印原始载荷。
      BASE_LOG_EVERY_N_SEC(Warning, 5,
                           "SharedUdpSocket dropped datagram: port={}, "
                           "payload_truncated={}, control_truncated={}, "
                           "missing_destination={}",
                           local_.port(), d.payload_truncated,
                           d.control_truncated, !d.info.local_address);
      continue;
    }
    // 记住本包开始时的序号上限，排除回调中新建的通道。
    const auto limit = next_order_;
    // 纯业务流量可直接查端点，跳过通用处理器快照。
    if (packet_handlers_->empty()) {
      DispatchChannel(d, limit);
      continue;
    }
    // 同一批次的下一份包会重新获取快照。
    auto snapshot = packet_handlers_;
    bool expired = false;
    bool consumed = false;
    bool checked_channels = false;
    for (const auto& r : *snapshot) {
      auto entry = r.entry.lock();
      if (!entry) {
        expired = true;
        continue;
      }
      // 通道逻辑优先级为 0。遇到同级处理器时，只尝试更早注册的通道。
      if (r.priority <= 0 && !checked_channels) {
        // 到达负优先级时，所有符合条件的通道都应已获得机会。
        checked_channels = r.priority < 0;
        if (DispatchChannel(d, checked_channels ? limit : r.order)) {
          consumed = true;
          break;
        }
      }
      // 通用处理器消费当前包后不再向下分发。
      if (entry->handler(d)) {
        consumed = true;
        break;
      }
    }
    // 只有高优先级处理器或尚未越过零优先级时，再检查剩余通道。
    if (!consumed && !checked_channels) {
      DispatchChannel(d, limit);
    }
    // 引用只剩成员和当前局部快照时，原地清理不会破坏其他遍历。
    if (expired && snapshot == packet_handlers_ && snapshot.use_count() == 2) {
      std::erase_if(*snapshot, [](const auto& r) { return r.entry.expired(); });
    }
  }
}
```

```text
收到一份完整数据报 → 记录 limit = next_order_
    ├── 无通用处理器 → 直接查询端点索引
    └── 有通用处理器
        ├── 正优先级 → 例如先检查 STUN 响应
        ├── 零优先级 → 匹配的业务通道与通用处理器按序号执行
        └── 负优先级 → 前面无人消费时才轮到
每次返回 true → 当前包结束 → 继续下一份包
```

例如同一优先级先后注册了观察者 A、通道 C 和观察者 B。A 返回 `false`，处理 B 之前会先检查 C。若 A 的回调关闭 C 并创建同端点的新通道，后者序号已达到本包的 `limit`，本包将继续交给 B。这样既能按端点查找，又不会让新通道收到注册之前的数据。

### 6.1 一次回调里同时新增和取消订阅

设批次包含 P1、P2。通用处理器的初始列表为 A(100)、B(50)、C(0)。处理 P1 时，A 注册 D(80) 并保存句柄，同时释放 B 的最后一个句柄。假设没有其他强引用持有 B，A 返回 `false`。

| 时刻 | 当前动作 | 结果 |
|---|---|---|
| ① | P1 获取快照 | 候选顺序是 A、B、C |
| ② | A 注册 D | 当前列表变为 A、D、B、C，P1 仍遍历旧列表 |
| ③ | A 释放 B 后返回 | 旧列表中 B 的弱引用无法提升，P1 跳过 B，继续交给 C |
| ④ | P2 获取快照 | 依次尝试 A、D。若 D 返回 `true`，本包分发结束 |
| ⑤ | 下一次清理 | 注册新处理器，或安全遍历到失效项后，清除 B 的旧槽位 |

如果 A 取消的是自身，`entry` 已经临时持有 A，当前调用能够执行完毕。整个过程发生在同一个 Executor 线程上。列表快照解决回调重入造成的遍历失效问题，不提供并发读写保护。

把上表中的两个列表画出来，可以看到 `snapshot` 和 `packet_handlers_` 是从哪一步开始分开的。

```text
P1 开始
    snapshot ──────────┐
    packet_handlers_ ──┴──► [ A, B, C ]

A 注册 D，随后释放 B 的最后一个句柄
    P1 的 snapshot ───────► [ A,    B×, C ]   → A 返回 false 后轮到 C
    packet_handlers_ ─────► [ A, D, B×, C ]

P2 开始
    新 snapshot ───────┐
    packet_handlers_ ──┴──► [ A, D, B×, C ]   → A 返回 false 后轮到 D
```

`B×` 表示槽位仍在，注册项已经销毁。P1 看不到新增的 D，也不会调用已经失效的 B。

### 6.2 返回 true 是否意味着应用收到了包？

`true` 只说明该包的分发到此结束。业务通道可能已经把包交给应用，也可能将它放进早到包队列，或因队列已满而丢弃。若所有处理器都返回 `false`，当前函数也不会保留这份包。排查丢包时，应分别观察元数据检查、匹配结果以及消费后的处理。

## 7. STUN 和业务通道怎样共享一个端口？

### 7.1 两笔并发事务如何认领自己的响应？

[Bind](../../p2p/stun/stun.cc#L50) 在发送请求之前先注册处理器，避免快速返回的响应在订阅建立前到达。

[`stun.cc:66–93`](../../p2p/stun/stun.cc#L66)

```cpp
  auto subscription = io->RegisterPacketHandler(
      // 控制报文处理器使用优先级 100，先于优先级 0 的业务通道。
      100,
      [result, expected, id = req.id](auto& d) {
        // 先比较预期回复来源。要求服务器切换回复地址时，expected 可以不同于请求目的地。
        if (d.peer != expected) {
          return false;
        }
        // 来源相同仍可能属于其他事务，需要继续解码。
        auto m = Decode(d.payload);
        // 核对响应类别、事务 ID、可选的响应来源属性和地址族。
        if (!m || !m->response || m->id != id ||
            (m->origin && m->origin != expected) ||
            m->mapped->host().family() != expected.host().family()) {
          return false;
        }
        // 保存响应和本包实际到达的本地端点，再唤醒等待协程。
        result->reply = {m, *d.info.local_address};
        result->ready.trigger();
        // 事务已认领此包，后面的处理器不再收到它。
        return true;
      },
      // 底层接收错误也会唤醒事务，但以失败结束。
      [result](auto) {
        result->failed = true;
        result->ready.trigger();
      });
```

同一个事务[最多尝试发送三次](../../p2p/stun/stun.cc#L94)，复用编码结果、事务 ID 和同一份订阅。等待间隔依次为 `ms`、`2 × ms`、`4 × ms`。较早一次发送的迟到响应仍能匹配此事务。协程结束时局部 `subscription` 被释放。相比之下，[StunServer](../../p2p/stun/stun.cc#L143) 把处理请求的订阅放在成员容器里，持续接收后续请求。

回到开头，假设 A 和 B 都在等待同一服务器的回复，A 先注册。两个事务的优先级都是 100，业务通道 C 的优先级为 0。

| 到达的包 | 事务 A | 事务 B | 业务通道 C |
|---|---|---|---|
| B 的响应 | 来源符合，但事务 ID 不同，返回 false | 匹配并唤醒 B，返回 true | 不调用 |
| 来自另一个业务对端的数据 | 来源不同，返回 false | 若仍有效则返回 false，否则跳过 | 端点匹配，进入通道处理 |
| A 的响应 | 匹配并唤醒 A，返回 true | 不调用 | 不调用 |

事务能并发等待，依靠的是每个事务拥有独立的匹配条件和等待状态。数据报在同一个接收回调里按顺序接受检查。要继续追踪多目标 NAT 探测，可以阅读 [NAT 类型检测源码分析](nat_detection_cn.md)。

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

### 7.2 地址对如何定位通道？原来的 Group 描述了什么？

[`shared_udp_socket.h:120–133`](../../p2p/core/shared_udp_socket.h#L120)

```cpp
  struct AddressPair {
    // 按角色分别比较 local 和 peer，交换两者会改变查找方向。
    bool operator==(const AddressPair&) const = default;

    // 收到数据报的具体本地地址及端口。
    base::SocketAddress local;
    // 发送数据报的对端地址及端口。
    base::SocketAddress peer;
  };

  struct AddressPairHash {
    // 对整对地址计算哈希，遇到碰撞仍由相等比较确认。
    size_t operator()(const AddressPair& addresses) const noexcept;
  };
```

`AddressPair` 由两个 `base::SocketAddress` 组成，每个地址都包含 IP、端口和作用域 ID。它只确定一组可能共享同一通信路径的通道。组内具体使用哪一个通道，由分类器返回的 `ChannelId` 决定。因此，`channels_by_pair_` 用地址对查组，`channel_entries_` 用 ID 查单个节点。

旧版 `std::map<uint64_t, Group> groups_` 的每个元素只描述一个通道。多个使用相同本地地址、对端地址和分类器的通道才组成一个逻辑组。旧表按 ID 查找需要 O(log C)，而创建冲突检查和收包时寻找端点还可能逐个遍历 C 个通道。当前实现把单个通道的记录命名为 `ChannelEntry`，分别建立端点和 ID 索引。

[`shared_udp_socket.h:148–158`](../../p2p/core/shared_udp_socket.h#L148)

```cpp
  struct ChannelEntry {
    // 借用地址对索引中的键，同组通道共享同一份地址。
    const AddressPair* addresses;
    // 比较分类器对象身份，实际所有权由通道状态中的 opts 持有。
    const void* classifier_identity;
    // 通道和通用处理器使用同一种排序槽位。
    PacketHandlerSlot handler_slot;
    // 选中目标通道后直接交付，避免重复分类。
    std::weak_ptr<const PacketHandler> deliver_packet;
  };
  // 同一地址对按创建顺序维护链表。
  using ChannelList = std::list<ChannelEntry>;
```

`ChannelEntry` 描述单个通道，两张索引表则由整个 Socket 持有。沿地址对查找时先得到链表，沿 ID 查找时直接定位其中一个节点。

[`shared_udp_socket.h:162–168`](../../p2p/core/shared_udp_socket.h#L162)

```cpp
  // 地址对决定数据报属于哪一组通道。
  std::unordered_map<AddressPair, ChannelList, AddressPairHash>
      channels_by_pair_;
  // ID 索引指向同一批节点，不会额外复制通道状态。
  std::unordered_map<uint64_t, ChannelList::iterator> channel_entries_;
  // 两类处理器共用同一个递增序号，用于确定同优先级时的先后顺序。
  uint64_t next_order_ = 0;
```

例如，视频和音频共用一个对端，控制通道使用另一个对端。业务用途和 ID 均为示例。下图中的两张表引用同一批节点。

```text
channels_by_pair_（键为本地端点和远端端点）
├── 192.168.1.10:5000 + 203.0.113.1:6000
│   └── [视频 ID 21] ──► [音频 ID 22]     共用分类器 F
└── 192.168.1.10:5000 + 203.0.113.2:7000
    └── [控制 ID 23]                      独占端点对

channel_entries_（键为 ChannelId）
    21 ──► 视频节点        22 ──► 音频节点        23 ──► 控制节点
```

`PendingBudget::ids` 另外承担跨 Socket 的 ID 占用检查。它不持有节点，也不参与收包查找。

### 7.3 创建通道时怎样判断冲突？

[TransportChannel::Create](../../p2p/core/transport_channel.cc#L62) 校验具体端点后，先查端点对。若已有通道，只有双方使用同一非空分类器对象才能共享。两份功能相同但地址不同的分类器也会冲突。分类器模式要求上层提供非零 ID。端点冲突检查通过后，还要在共享预算中成功占用 ID。

[`transport_channel.cc:89–119`](../../p2p/core/transport_channel.cc#L89)

```cpp
  // 具体路径与绑定地址在通道存活期间保持不变。
  s->requires_source = io->local() != local;
  // 回调借用上下文地址，调用期间由下方的别名引用保护。
  s->handler.handler = [p = s.get()](auto& d) { return p->DispatchPacket(d); };
  s->handler.error_handler = [p = s.get()](auto err) {
    // 关闭会清空 callbacks，旧错误快照不能再通知该通道。
    if (auto c = p->callbacks) {
      Context::Guard guard(*p);
      c->error(std::move(err));
    }
  };
  // 指针指向成员，引用计数与 s 共享。
  SharedUdpSocket::Subscription subscription(s, &s->handler);
  std::shared_ptr<const SharedUdpSocket::PacketHandler> delivery;
  // 只有共享分类器需要从其他通道直接投递到这里。
  if (opts.classifier) {
    s->deliver_packet = [p = s.get()](auto& d) { return p->Deliver(d); };
    delivery = {s, &s->deliver_packet};
  }
  // 仅为首次出现的地址对创建链表。
  if (group == io->channels_by_pair_.end()) {
    group = io->channels_by_pair_.try_emplace(addresses).first;
  }
  auto& channels = group->second;
  // 链表仅保存弱引用，并按注册顺序追加。
  channels.push_back({&group->first,
                      opts.classifier.get(),
                      {0, io->next_order_++, subscription},
                      delivery});
  // 通过 ID 可直接定位链表节点。
  io->channel_entries_.emplace(opts.id.value, std::prev(channels.end()));
```

`subscription(s, &s->handler)` 使用 `shared_ptr` 的别名构造函数。分发时，`entry.lock()` 得到的指针指向处理器，同时保活包含它的 `Context`。因此回调可以直接使用 `p`，省去第二次弱引用提升。这里有一个约束，必须在持有别名强引用期间调用回调，不能单独复制函数并延迟执行。

分类器选中其他通道时，`deliver_packet.lock()` 同样保活目标上下文。即使目标在接收回调中销毁句柄并删除链表节点，正在执行的函数仍然有效。返回后不再访问该节点。

端点表扩容会使其自身的迭代器失效，但指向现有键的指针仍有效。ID 表存放的是链表迭代器。只要对应节点未被删除，其他通道插入、退出和哈希表扩容都不会使这个位置失效。

### 7.4 从数据报找到最终接收通道

[`shared_udp_socket.cc:216–243`](../../p2p/core/shared_udp_socket.cc#L216)

```cpp
bool SharedUdpSocket::DispatchChannel(const base::ReceivedDatagram& d,
                                      uint64_t limit) {
  if (channels_by_pair_.empty()) {
    return false;
  }
  // 通配绑定也使用每份包实际到达的本地端点。
  const AddressPair addresses{*d.info.local_address, d.peer};
  auto it = channels_by_pair_.begin();
  // 只有一组端点时直接比较完整地址，省掉哈希运算。
  if (channels_by_pair_.size() == 1) {
    if (it->first != addresses) {
      return false;
    }
  } else {
    // 多个端点对时通过哈希查找，无须调用每个无关通道的回调。
    it = channels_by_pair_.find(addresses);
    if (it == channels_by_pair_.end()) {
      return false;
    }
  }
  // 同组有多个通道时，只调用队首通道的 DispatchPacket。
  const auto& first = it->second.front().handler_slot;
  // 序号必须早于当前分发边界，不能越过同级观察者或接收旧包。
  if (first.order >= limit) {
    return false;
  }
  // 在调用用户代码前取得临时强引用，调用后不再依赖链表节点。
  auto entry = first.entry.lock();
  return entry && entry->handler(d);
}
```

[AddressPairHash](../../p2p/core/shared_udp_socket.cc#L271) 直接读取地址族、IPv4 的 4 字节或 IPv6 的 16 字节、scope ID 和端口，对本地和对端分别混合。整个过程不拼接地址字符串。哈希值相同仍要比较完整的端点对。

[`transport_channel.cc:302–334`](../../p2p/core/transport_channel.cc#L302)

```cpp
bool TransportChannel::Context::DispatchPacket(
    const base::ReceivedDatagram& d) {
  // 独占地址对已经匹配成功，直接投递。
  if (!opts.classifier) {
    return Deliver(d);
  }
  // 分类器也可能关闭通道，执行期间保护当前操作。
  Guard g(*this);
  auto id = (*opts.classifier)(d);
  // 零表示没有匹配，消费后丢弃。
  if (!id) {
    return true;
  }
  // 命中队首自己的 ID，跳过哈希查询。
  if (id.value == opts.id.value) {
    return Deliver(d);
  }
  // 其他 ID 需要查表，并核对地址与分类器身份。
  auto it = io->channel_entries_.find(id.value);
  if (it != io->channel_entries_.end()) {
    const auto& target = *it->second;
    if (target.addresses->local == local && target.addresses->peer == peer &&
        target.classifier_identity == opts.classifier.get()) {
      // 提升目标弱引用，目标回调可安全地移除自身节点。
      if (auto deliver = target.deliver_packet.lock()) {
        (*deliver)(d);
      }
    }
  }
  return true;
}
```

```text
来自 203.0.113.1:6000 的音频包 → 命中第一组
    ↓
视频节点是队首 → 执行共享分类器 F 一次 → 返回 ID 22
    ↓
channel_entries_.find(22) → 验证端点对与分类器身份
    ↓
音频节点的 deliver_packet → Context::Deliver → 交付或暂存
```

若 F 返回 23，虽然 ID 存在，但远端不同，控制通道不会收到这份包。若返回 0 或找不到 ID，当前包同样到此结束。

### 7.5 队首关闭后谁负责下一份包？

[Context::Close](../../p2p/core/transport_channel.cc#L263) 清空应用回调，借助 ID 索引删除对应链表节点，再删除 ID 索引项。若视频通道先关闭，音频节点自然成为新队首，下一份包仍由分类器 F 处理。最后一个通道关闭时才移除端点表中的键。清空早到包后，仍需等待活动操作结束，才能把 ID 归还给服务级预算。

```text
关闭 ID 21 → 端点链表 [21, 22] 变为 [22] → ID 22 接管分类
关闭 ID 22 → 端点链表为空 → 删除整个端点键
旧回调全部退出 → Finish → 释放对应的服务级 ID
```

## 8. SendBatch 如何复用发送队列？

[`shared_udp_socket.h:93–96`](../../p2p/core/shared_udp_socket.h#L93)

```cpp
  base::Status SendBatch(std::span<const base::Datagram> d,
                         base::UdpSocket::SendBatchCallback cb) {
    // 直接转交给底层发送队列，包装层不复制载荷，也不经过接收处理器列表。
    return socket_->SendBatch(d, std::move(cb));
  }
```

发送时有两个结果需要分别处理。

| 阶段 | 判断依据 | 数据生命周期 |
|---|---|---|
| 提交 | `SendBatch` 的返回状态 | 提交被拒绝时不会执行完成回调，调用方应立即处理失败 |
| 完成 | 已受理批次的完成回调 | 载荷须保持有效且内容不变，直到完成回调到达 |

[TransportChannel::SendBatch](../../p2p/core/transport_channel.cc#L183) 提交之前校验路径，提前增加 `active`。同步拒绝时回退计数，提交成功后则由完成回调中的 `Guard` 保护用户回调。即使回调里关闭通道，通道状态也能维持到回调返回。这就是已停止收包的通道仍可能占用 ID 和 Socket 引用的原因。

创建时缓存 `requires_source`。通配绑定下，发送方必须显式给出路径的本地 IP。具体绑定允许省略源地址。两种情况都要检查每一包的对端、接口和显式源 IP，避免批次末尾的错误路径漏检。

[`transport_channel.cc:376–397`](../../p2p/core/transport_channel.cc#L376)

```cpp
base::Status TransportChannel::Context::Validate(Batch packets) {
  // 已经开始关闭时，无需再遍历批次。
  if (closing) {
    BASE_LOG_EVERY_N_SEC(Error, 5, "TransportChannel send after close: id={}",
                         opts.id.value);
    return base::FailedPreconditionError("channel closed");
  }
  // 每包都要校验，发现第一处错误就拒绝整个批次。
  for (auto& d : packets) {
    if (d.peer != peer || d.interface_index ||
        (d.source_address && *d.source_address != local.host()) ||
        // 直接检查建通道时缓存的标志，无需再次读取绑定地址。
        (requires_source && !d.source_address)) {
      BASE_LOG_EVERY_N_SEC(Error, 5,
                           "TransportChannel invalid send path: id={}, "
                           "local={}, expected_peer={}, actual_peer={}",
                           opts.id.value, local.ToString(), peer.ToString(),
                           d.peer.ToString());
      return base::InvalidArgumentError("wrong path");
    }
  }
  return base::Status();
}
```

接收侧的 `PendingBudget` 无法约束发送队列，也不统计 STUN 请求编码缓冲区。遇到发送积压时，需要查看提交结果和完成回调，调整早到包额度不会改变发送路径。

## 9. 析构函数为何还要等待 closed_event？

### 9.1 从最后一个引用到关闭完成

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
  // 移交底层对象的所有权，检查是否成功注册完成回调。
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
  // 等待回调注册失败与回调执行时报告的错误分开记录。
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

从调用协程的角度看，最容易漏掉的是 `reset()` 和析构之间的引用计数检查。

```text
先保存 closed_event → 释放自己的 Socket 引用
                           ↓
                    还有其他强引用吗？
                    ├── 有 → 等待其他持有者释放最后一份引用
                    └── 无 → 立即进入析构
                           ↓
                 ~SharedUdpSocket()
                           ↓
                 socket_->Close()
                           ↓
                 WaitClosed(完成回调) → 等待底层操作结束
                           ↓
                 socket.reset() 销毁底层对象
                           ↓
                 closed_event->trigger()
                           ↓
                 co_await *closed_event 完成
                           ↓
                 所有 Socket 和其他任务均已收尾 → 可以停止 Executor
```

图中的等待由调用协程通过事件完成。析构函数只负责发起关闭和安装回调，不会阻塞 Executor 线程。

### 9.2 调用方为什么要先保存事件？

[`main.cc:140–144`](../../examples/nat_detect/main.cc#L140)

```cpp
  // 先拷贝事件的共享指针，后面就不需要通过 Socket 访问它。
  auto closed_event = (*io)->closed_event();
  std::cout << "Primary socket: " << (*io)->local().ToString() << std::endl;
  // 等待当前探测结束，事务的局部订阅随之释放。
  auto result = co_await DetectNatType(*io, std::move(targets));
  // 释放 StatusOr 中保存的 Socket 强引用。其他持有者必须也能退出。
  io->reset();
  // 挂起当前协程，允许 Executor 继续运行，直到关闭回调触发事件。
  co_await *closed_event;
```

如果先等待事件，准备在等待结束后再释放自己持有的最后一个 Socket 引用，析构就无法开始。另一种常见情况是只释放局部变量，`StunServer::sockets_`、通道状态或另一个容器仍持有强引用。需要逐个检查持有者，单独释放订阅不会自动清空这些引用。

| 操作 | 可以确认的事实 | 还需要检查什么 |
|---|---|---|
| 释放最后一份订阅句柄 | 注册项在活动引用结束后失效 | 其他处理器和 Socket 可以继续工作 |
| `co_await channel->async_close()` | 该通道已完成收尾，释放自己的 ID 和 Socket 引用 | 其他通道或事务可能仍在使用 Socket |
| `io->reset()` | 当前调用方释放了自己的强引用 | 这是否是最后一份强引用？ |
| `co_await *closed_event` | 底层 Socket 对象已经销毁 | 若还有其他 Socket，应分别等待它们完成关闭 |

### 9.3 怎样根据日志判断关闭进度？

`SharedUdpSocket` 使用 `base/logging.h` 的宏。宿主负责在开始工作前安装 `base::Logger`。`nat_detect` 和 `stun_server` 示例在创建 Executor 前安装 INFO 级控制台日志，日志输出到标准错误流。正常数据包、通用处理器注册、事务重试和匹配失败都不会产生逐包日志。

| 级别 | 日志内容 | 如何解读 |
|---|---|---|
| INFO | `constructed` → `receiving` | 构造完成时还没有绑定地址。看到 receiving 才说明绑定和接收启动都成功 |
| INFO | `destroying` → `closed` | 前者开始异步关闭，后者表示完成回调已销毁底层对象。可通过端口对应两条记录 |
| WARN | `dropped datagram` | 载荷或控制信息被截断，或缺少本地地址。使用 base 的限频宏，同一调用点跨 Socket 共享 5 秒窗口，日志条数不能用作丢包计数 |
| ERROR | `Open`、绑定、地址查询、目的地址能力、启动接收或运行期间接收失败 | 在失败位置记录原因。一次 Socket 级接收错误只在分发给各处理器前记录一次 |
| ERROR | `WaitClosed failed` 或 `close failed` | 前者代表注册完成回调失败，后者代表回调已执行但底层返回错误 |

如果打开底层对象之前就失败，析构会记录未取得 UDP Socket 并直接返回。若绑定失败，关闭日志中的端口可能为 0，此时应查看更早的绑定错误记录。

### 9.4 如何区分通道析构和通道关闭？

[TransportChannel](../../p2p/core/transport_channel.cc#L18) 的日志用 `id` 关联同一通道的事件。构造成功时还会记录本地地址、对端地址和是否启用分类器。接收启动时记录早到包数量和字节数。开始关闭时的 `active` 反映当时尚未完成的操作和回调数量。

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

限频窗口由同一调用点上的所有通道共享。正常数据包收发、分类和暂停期间的预期丢包不打印。Socket 级接收错误由 `SharedUdpSocket::DispatchError` 统一记录，通道只转发给应用的错误回调。

## 10. 如何从测试验证这些结论？

### 10.1 对照现有 M2 测试

| 测试入口 | 阅读时重点跟踪的变量和行为 |
|---|---|
| [MultiSocket](../../tests/m2.cc#L224) | 多个服务端共享预算，订阅集合维持处理器寿命，关闭事件单独保存 |
| [Channels](../../tests/m2.cc#L277) | 将共享包数上限设为 1，观察早到包计数、暂停接收、通道关闭和 ID 回收 |
| [Reordered](../../tests/m2.cc#L374) | 对照请求与响应的事务 ID，观察乱序返回时的匹配 |
| [Transactions](../../tests/m2.cc#L411) | 同优先级处理器的先后顺序、错误事务 ID、重传、取消订阅和反复关闭 |
| [Rectangle](../../tests/m2.cc#L500) | Linux 条件下通过四个本地端点验证 STUN 改变响应来源的场景 |

`Transactions` 中先注册观察者，再注册同优先级的拦截器。观察者计数后返回 `false`，拦截器对首个请求返回事务 ID 不匹配的响应并消费请求，第二次才放行。正常服务处理器优先级更低。

[`m2.cc:444–451`](../../tests/m2.cc#L444)

```cpp
    CHECK(n.mapped == client->local() &&
          n.mapping == MappingBehavior::Unknown && attempts == 2);
    // 观察者看到了首包和重传包。若拦截器先消费首包，计数就不会达到 2。
    CHECK(observed == 2);
    // 释放观察者订阅，保留服务器和其他处理器。
    observer.reset();
    std::vector<Address> targets{target};
    NatDetectionResult result =
        co_await DetectNatType(client, targets, {1}, 10);
    // 又完成了一轮探测，旧计数仍为 2，说明观察者已经退出。
    CHECK(observed == 2);
```

在已启用测试并完成构建的 CMake 构建目录中，可以单独执行 M2 用例。

```sh
ctest -C Release -R "^p2p_m2$" --output-on-failure
```

### 10.2 排查问题时从哪一层开始？

| 现象 | 优先检查 |
|---|---|
| 注册成功却从来不回调 | 是否保存了 `Subscription`，是否有更高优先级处理器先返回 `true` |
| 抓包能看到响应，STUN 仍超时 | 包是否被截断、是否有本地地址、实际来源与事务 ID 是否符合当前请求 |
| 某个通道有空余容量仍丢包 | 查看共享 `bytes`、`packets`，以及通道是否已经执行过 `StopReceive` |
| 回调内注册了处理器却没收到当前包 | 当前包使用注册前的快照，观察下一份包 |
| 通道关闭后立刻复用 ID 失败 | 查看 `active` 是否归零、`Finish` 是否已执行 |
| 等待关闭事件一直不返回 | 查找仍持有 Socket 的通道、服务端、协程或容器，并确认 Executor 仍在运行 |

### 10.3 成本由什么决定？

令 C 为当前 Socket 的通道数，H 为通用处理器槽位数，包含尚未清掉的失效项。以下成本不包含应用回调、分类器自身的计算和早到包复制。

| 操作 | 旧实现 | 当前实现 |
|---|---|---|
| 创建通道时检查端点冲突 | O(C) 遍历 | 平均 O(1) 查端点对 |
| 只有业务通道时定位目标端点 | 最坏遍历 C 个处理器 | 单端点直接比较，多端点平均 O(1) |
| 分类器返回 ID 后查找通道 | O(log C) | 平均 O(1) |
| 关闭时解除索引 | O(log C) 删除树节点 | 平均 O(1) 查表并摘除链表节点 |
| 注册通用处理器 | 复制包含通道的整个列表 | O(H)，仅在有快照时复制列表，普通情况复用容量 |
| 同时有通用处理器和业务通道 | 最坏检查 H + C 项 | 按哈希平均成本计算为 O(H + 1)，同级通用处理器可能多次触发端点查询 |
| 底层接收错误 | 线性通知 | 合并并排序，O((H + C) log(H + C)) |

这些哈希表在大量碰撞时可能退化到线性查找，扩容也有额外成本。端点表、ID 表和链表节点增加了内存占用。错误通知保留原有顺序，额外排序只在错误路径发生。服务级 ID 集合也使用哈希表，自动选号若遇到连续占用的编号，仍需逐个跳过。

### 10.4 如何复现和解读 CPU 测量？

[分发回归测试与基准](../../tests/socket_dispatch.cc) 直接回放 `ReceivedDatagram`，避免真实网络收发、丢包和重传干扰。默认测试包含同批次增删订阅、同级顺序、错误广播、替换通道、跨端点分类、扩容后查找、队首移除和索引回收。Windows Release 构建目录中可用以下命令执行。

```powershell
ctest -C Release -R "^p2p_socket_dispatch$" --output-on-failure
.\tests\Release\p2p_socket_dispatch.exe --benchmark
```

下表记录引入 SharedUdpSocket 双索引时的历史数据，当时尚未加入通道校验和早到包基准。每个规模重复 5 轮，取单包耗时中位数。新旧可执行文件各运行 7 次，交替先后次序，再取中位数。不同端点场景固定命中最后注册的通道，代表旧实现需要扫描完整列表的情况。共享端点场景由同一个分类器直接返回末尾 ID。每轮都核对实际交付次数。

| 通道数 | 不同端点，优化前 → 后（纳秒/包） | 共享端点，优化前 → 后（纳秒/包） |
|---:|---:|---:|
| 1 | 43.07 → 37.91 | 65.02 → 60.27 |
| 16 | 329.04 → 41.20 | 66.11 → 60.52 |
| 256 | 4,978.40 → 41.20 | 67.14 → 61.28 |
| 1,024 | 20,117.20 → 42.80 | 68.21 → 60.40 |

1,024 个不同端点的批量创建耗时中位数从 19,955 微秒降至 621 微秒。用 Windows `GetProcessTimes` 统计整套基准每次运行的用户态与内核态 CPU 时间之和，中位数从 875 毫秒降至约 172 毫秒，降幅约 80%。这是固定回放工作量下整个基准进程的 CPU 用时，包含建通道及释放等操作。真实应用的 CPU 占用率还受流量分布、系统调用和业务回调影响。

### 10.5 TransportChannel 优化减少了哪些开销？

本轮基线已包含第 10.4 节的双索引。新旧程序使用同一份扩展后的 `--benchmark`，在本机 Windows Release 环境交替运行各 7 次，表中列出每包耗时的中位数。收包场景仍按第 10.4 节每轮取 5 次测量的中位数。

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

**复杂度和内存成本**　分类命中自身只需一次 ID 比较，其他通道仍为平均 O(1) 查找。校验 N 个描述符最坏为 O(N)。缓存长度为 L 的载荷必须复制 O(L) 字节，元数据追加为摊销 O(1)。队列只在首次订阅前写入，回放时递增 `head`，无需移动后续元素。扩容会暂时增加内存用量，已读槽位保留到队列排空或关闭。关闭时更新配额只需 O(1)，释放 K 个队列元素仍需 O(K)。

**回调重入**　[CheckChannelLifetime](../../tests/socket_dispatch.cc) 覆盖目标接收时销毁自身、回放第 17 包时关闭并释放剩余 15 包、回调中重新订阅、错误回调中销毁通道，以及批次末尾路径非法的情况。测试同时检查索引、ID、包数和字节数是否全部归还。
