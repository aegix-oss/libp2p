# 004 SocketPool 如何管理直连端口和共享监听器

[M3 学习目录](../m3_implementation.md) · [下篇 005](005-punch_validator_cn.md)

A 在信令里说“候选 3”，B 为什么可以从自己的第一个 Socket 回包？先跟踪一个端口从绑定、登记、订阅到释放的全过程，再看两端如何约定同一个路径编号。

## 1. 模块框架

![端口来源与持有者](figures/004-socket_pool-architecture.svg)

[TraversalTask](../../p2p/agent/traversal_task.h) 为一笔事务持有一个池。[Context](../../p2p/core/context.h) 将打开或借用 Socket 与注册收包回调配对。跨事务共享的是 [PunchListenerPool](../../p2p/punch/punch_listener.cc) 里的监听器。

## 2. 三种编号各自解决什么问题

![双栈直连加一轮普通打洞的示例](figures/004-socket_pool.svg)

图中用两个直连端口和一个映射端口举例。对称打洞可以继续追加候选。`kMaxPairs = 2 + rounds::kCount`，当前为两个 Host 和四个打洞轮次预留空间。`reserve` 避免追加时移动已被回复协程引用的候选。

| 标识 | 谁分配 | 如何使用 |
|---|---|---|
| `SocketId` | 本地池按成功登记顺序从 1 开始 | `Find` 取出本机 IO，0 表示无效 |
| `pair_id` | 直连由事务发起方分配，映射由打洞主动方分配 | 两端交换，直连用 1、3，映射用[分轮偶数](011-punch_algorithms_cn.md) |
| `selected_pair_index` | 本端 `Prepare` | 索引本地候选数组，顺序可因提示而改变 |

还要区分两个地址。`io->local()` 是实际绑定的本地地址，`Candidate::address` 可以是 STUN 观测的映射或预测值。交付时本地端点取前者，远端取已验证的 `pair.check.peer()`。

## 3. 从调用方进入源码

```mermaid
flowchart LR
  D[Gather / Attempt] --> O[OpenSocket]
  S[Serve] --> A[AttachSocket]
  O --> P[SocketPool]
  A --> P
  P -->|有效 SocketId| R[Subscribe]
  R --> C[候选配对]
  C --> F[Find 与 async_send]
  F --> T[Finish 与 async_stop]
```

### 3.1 打开失败会留下空槽吗

[context.cc · L6–20](../../p2p/core/context.cc#L6-L20)

```cpp
base::StatusOr<SocketId> Context::OpenSocket(base::IpAddress ip) {
  auto id = pool.Open(executor, ip, options, budget);
  if (id.ok()) {
    subscribe(*id);
  }
  return id;
}

SocketId Context::AttachSocket(SharedUdpSocket::Ptr socket) {
  auto id = pool.Attach(std::move(socket));
  if (id) {
    subscribe(id);
  }
  return id;
}
```

[socket_pool.cc · L17–53](../../p2p/socket_pool/socket_pool.cc#L17-L53)

```cpp
base::StatusOr<SocketId> SocketPool::Open(
    base::Executor& e,
    base::IpAddress ip,
    base::SocketOptions options,
    std::shared_ptr<PendingBudget> budget) {
  if (transaction_.empty() || sockets_.size() >= capacity_) {
    return base::FailedPreconditionError("pool closed or full");
  }
  options.address_family = ip.family();
  auto io = SharedUdpSocket::Open(e, {ip, 0}, options, std::move(budget));
  if (!io.ok()) {
    BASE_LOG_EVERY_N_SEC(Warning, 5, "Candidate bind failed: tx={} error={}",
                         transaction_.ToString(), io.status().ToString());
    return io.status();
  }
  sockets_.push_back({std::move(*io), false});
  LOGI("Candidate socket opened: tx={} socket={} family={}",
       transaction_.ToString(), sockets_.size(), ip.IsIPv4() ? "IPv4" : "IPv6");
  return SocketId{sockets_.size()};
}

SocketId SocketPool::Attach(SharedUdpSocket::Ptr io) {
  if (!io || transaction_.empty() || sockets_.size() >= capacity_ ||
      std::any_of(sockets_.begin(), sockets_.end(),
                  [&](const Entry& entry) { return entry.io == io; })) {
    return {};
  }
  sockets_.push_back({std::move(io), true});
  return SocketId{sockets_.size()};
}

SharedUdpSocket::Ptr SocketPool::Find(SocketId id) const {
  if (!id || id.value > sockets_.size()) {
    return {};
  }
  return sockets_[id.value - 1].io;
}
```

`Open` 先验证事务和容量，再按 IP 地址族绑定临时端口。只有成功才追加。`Attach` 只登记已有 IO，拒绝重复引用。两条路径都在拿到有效编号后才订阅。假设第一次绑定失败，第二次成功，第二次返回的仍是 1。[DirectConnector::Gather](../../p2p/direct/direct_connector.cc#L5-L22) 也只在成功时递增奇数编号。

### 3.2 双栈地址顺序相反时怎样配对

假设 A 先收集 IPv4 再收集 IPv6，B 顺序相反。B 的 `AnswerOffer` 按 A 的顺序寻找类型和地址族相同的本地候选。看下面两行赋值，`pair_id` 取自远端，`socket` 来自本地。

[traversal_flow.cc · L204–224](../../p2p/agent/traversal_flow.cc#L204-L224)

```cpp
  for (auto remote : req.candidates) {
    for (auto& local : candidate_pairs) {
      if (local.local.type != remote.type ||
          local.local.address.host().family() !=
              remote.address.host().family()) {
        continue;
      }
      detail::CandidatePair pair;
      pair.local = local.local;
      pair.local.pair_id = remote.pair_id;
      pair.socket = local.socket;
      pair.remote = remote;
      pair.enabled = remote.type == CandidateType::Host;
      if (!pair.check.Start(remote.address).ok()) {
        continue;
      }
      reply.listeners.push_back(pair.local);
      matched.push_back(std::move(pair));
      break;
    }
  }
```

| 地址族 | A 通告的 pair_id | B 的 SocketId | B 应答的 pair_id |
|---|---|---|---|
| IPv4 | 1 | 2 | 1 |
| IPv6 | 3 | 1 | 3 |

A 的 [SendOffer](../../p2p/agent/traversal_flow.cc#L159-L192) 先核对整份应答，再逐对启动校验。有效的直连提示可以交换两个候选的优先顺序，原来的 SocketId 仍跟着候选走。

### 3.3 从线上事务号回到本地发送端口

[traversal_task.cc · L278–300](../../p2p/agent/traversal_task.cc#L278-L300)

```cpp
coro::Task<void> TraversalTask::Send(CandidatePair& pair,
                                     HandshakePacketType type,
                                     Challenge value) {
  if (!live()) {
    co_return;
  }
  if (attempts_ >= kSendBudget) {
    Fail(Reason::kProbeBudgetExhausted);
    co_return;
  }
  ++attempts_;
  auto packet =
      EncodeHandshakePacket({type, wire, token, pair.local.pair_id, value});
  // The encoded array is owned by this frame through async_send completion.
  auto status =
      co_await pool.async_send(id, pair.socket, pair.check.peer(), packet);
  if (status.ok()) {
    ++sent_packets;
    if (type == HandshakePacketType::ConfirmAck && live()) {
      confirmed.trigger();
    }
  }
}
```

[socket_pool.cc · L55–73](../../p2p/socket_pool/socket_pool.cc#L55-L73)

```cpp
base::coro::Task<base::Status> SocketPool::async_send(TransactionId id,
                                                      SocketId socket,
                                                      base::SocketAddress to,
                                                      base::ConstBuffer bytes) {
  auto io = Find(socket);
  if (!io || id != transaction_ ||
      to.host().family() != io->local().host().family()) {
    co_return base::InvalidArgumentError("unregistered candidate");
  }
  // Keep the descriptor and socket in this frame while the sender owns bytes.
  base::Datagram packet{{&bytes, 1}, to};
  auto result = co_await io->async_send(packet);
  if (!result.status.ok()) {
    BASE_LOG_EVERY_N_SEC(Warning, 5,
                         "Punch send failed: tx={} socket={} error={}",
                         id.ToString(), socket.value, result.status.ToString());
  }
  co_return result.status;
}
```

同时发起时，控制包里的 `wire` 可能与本地 `id` 不同。池用后者确认调用者属于本事务，再按 `pair.socket` 查 IO。`packet` 的编码字节留在上层发送协程帧，池的协程帧保留描述符和 IO 引用，直至异步发送结束。

### 3.4 为什么不能等待每个端口关闭

[TraversalTask::Finish](../../p2p/agent/traversal_flow.cc#L397-L418) 仅在发布成功时传入获胜端口，其余路径传入空编号。

[socket_pool.cc · L75–92](../../p2p/socket_pool/socket_pool.cc#L75-L92)

```cpp
base::coro::Task<void> SocketPool::async_stop(SocketId published) {
  LOGI("SocketPool stopping: tx={} sockets={} published_socket={}",
       transaction_.ToString(), sockets_.size(), published.value);
  std::vector<std::shared_ptr<base::coro::Event>> events;
  for (size_t i = 0; i < sockets_.size(); ++i) {
    const auto& entry = sockets_[i];
    if (i + 1 != published.value &&
        (!entry.borrowed || entry.io.use_count() == 1)) {
      events.push_back(entry.io->closed_event());
    }
  }
  sockets_.clear();
  transaction_ = {};
  for (auto& event : events) {
    co_await *event;
  }
  LOGI("SocketPool drained: closed_sockets={}", events.size());
}
```

| 池条目 | 要等 closed_event 吗 | 原因 |
|---|---|---|
| 获胜端口 | 否 | 已交付通道继续持有 |
| 未获胜的自建端口 | 是 | 事务负责排空 |
| 未获胜的借用端口 | 仅池持有最后一份 IO 引用时 | 缓存或其他通道可能继续使用 |

先保存关闭事件，再清空所有引用，最后挂起等待。如果仍握着最后一份 IO 引用就等关闭，关闭条件本身无法满足。可在 [tests/m3.cc](../../tests/m3.cc) 的 `ContextSockets`、`PoolLifecycle` 和 `SharedListener` 中分别观察订阅、池清理和跨事务复用。

[M3 学习目录](../m3_implementation.md) · [下篇 005](005-punch_validator_cn.md)
