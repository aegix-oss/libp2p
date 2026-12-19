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

[![端口从登记到释放](figures/004-flow.svg)](figures/004-flow.svg)

[查看大图](figures/004-flow.svg)

### 3.1 打开失败会留下空槽吗

[context.cc · L6–20](../../p2p/core/context.cc#L6-L20)

```cpp
base::StatusOr<SocketId> Context::OpenSocket(base::IpAddress ip) {
  // 把执行器、Socket 选项和共享预算一并交给池，端口由系统分配。
  auto id = pool.Open(executor, ip, options, budget);
  if (id.ok()) {
    // 只有登记成功才订阅。回调以后用这个本地编号定位实际收包端口。
    subscribe(*id);
  }
  return id;
}

SocketId Context::AttachSocket(SharedUdpSocket::Ptr socket) {
  // 监听池已完成绑定，这里只把现有 IO 的一份强引用交给事务池。
  auto id = pool.Attach(std::move(socket));
  if (id) {
    // 即使复用同一个监听器，每笔事务也需要自己的握手订阅。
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
  // async_stop 会清空事务 ID。停止后或达到容量上限时，
  // 不再申请端口。
  if (transaction_.empty() || sockets_.size() >= capacity_) {
    return base::FailedPreconditionError("pool closed or full");
  }
  // 用本地 IP 决定地址族，端口 0 表示交给系统挑选空闲端口。
  options.address_family = ip.family();
  auto io = SharedUdpSocket::Open(e, {ip, 0}, options, std::move(budget));
  if (!io.ok()) {
    BASE_LOG_EVERY_N_SEC(Warning, 5, "Candidate bind failed: tx={} error={}",
                         transaction_.ToString(), io.status().ToString());
    // 绑定失败时还没有写入 sockets_，下一次成功仍可使用这个编号。
    return io.status();
  }
  // false 表示由本池创建。先追加再取长度，
  // 因此首个有效 SocketId 是 1。
  sockets_.push_back({std::move(*io), false});
  LOGI("Candidate socket opened: tx={} socket={} family={}",
       transaction_.ToString(), sockets_.size(), ip.IsIPv4() ? "IPv4" : "IPv6");
  return SocketId{sockets_.size()};
}

SocketId SocketPool::Attach(SharedUdpSocket::Ptr io) {
  // 同一底层 IO 在本池中只登记一次，避免同一端口有两个本地编号。
  if (!io || transaction_.empty() || sockets_.size() >= capacity_ ||
      std::any_of(sockets_.begin(), sockets_.end(),
                  [&](const Entry& entry) { return entry.io == io; })) {
    return {};
  }
  // true 表示借用。关闭时还要看监听池或其他事务是否仍持有这个 IO。
  sockets_.push_back({std::move(io), true});
  return SocketId{sockets_.size()};
}

SharedUdpSocket::Ptr SocketPool::Find(SocketId id) const {
  // 先排除 0 和越界编号，防止后面做无符号减法时下溢。
  if (!id || id.value > sockets_.size()) {
    return {};
  }
  // 对外编号从 1 开始，数组下标从 0 开始。按值返回强引用，供调用方保活。
  return sockets_[id.value - 1].io;
}
```

`Open` 先验证事务和容量，再按 IP 地址族绑定临时端口。只有成功才追加。`Attach` 只登记已有 IO，拒绝重复引用。两条路径都在拿到有效编号后才订阅。假设第一次绑定失败，第二次成功，第二次返回的仍是 1。[DirectConnector::Gather](../../p2p/direct/direct_connector.cc#L5-L22) 也只在成功时递增奇数编号。

### 3.2 双栈地址顺序相反时怎样配对

假设 A 先收集 IPv4 再收集 IPv6，B 顺序相反。B 的 `AnswerOffer` 按 A 的顺序寻找类型和地址族相同的本地候选。看下面两行赋值，`pair_id` 取自远端，`socket` 来自本地。

[traversal_flow.cc · L195–235](../../p2p/agent/traversal_flow.cc#L195-L235)

```cpp
void TraversalTask::AnswerOffer() {
  TraversalNegotiated reply;
  auto& req = std::get<NegotiateTraversal>(selection->payload);
  // ...
  std::vector<detail::CandidatePair> matched;
  matched.reserve(kMaxPairs);
  // 按请求方给出的候选顺序配对。双方收集 IPv4、IPv6 的顺序可能相反。
  for (auto remote : req.candidates) {
    for (auto& local : candidate_pairs) {
      // 地址族和候选类型必须同时匹配。当前本地候选不合适就继续找下一个。
      if (local.local.type != remote.type ||
          local.local.address.host().family() !=
              remote.address.host().family()) {
        continue;
      }
      detail::CandidatePair pair;
      // 保留响应方自己的绑定地址，仅把线上编号改成请求方提供的 pair_id。
      pair.local = local.local;
      pair.local.pair_id = remote.pair_id;
      // SocketId 只在本地池中有效。
      // 例如远端的候选 3 可以对应本地端口编号 1。
      pair.socket = local.socket;
      pair.remote = remote;
      pair.enabled = remote.type == CandidateType::Host;
      // 每一对独立生成挑战。失败时不写入应答，
      // 也不把半初始化的候选加入 matched。
      if (!pair.check.Start(remote.address).ok()) {
        continue;
      }
      // 应答只携带本端候选。带有 SocketId 和校验状态的完整记录留在本机。
      reply.listeners.push_back(pair.local);
      matched.push_back(std::move(pair));
      // 这个远端候选已经配好，只退出内层循环，继续处理下一个远端候选。
      break;
    }
  }
  // ...
  // 只保留已配对的记录，发送应答前先保存结果，便于重传时复用。
  candidate_pairs = std::move(matched);
  this->reply = std::move(reply);
  negotiated = true;
  services.signals.Send(PunchSignaling::Response(*selection, *this->reply));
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
  // 回复任务可能排队到取消之后才运行。此时直接退出，不再消耗预算。
  if (!live()) {
    co_return;
  }
  // 预算属于整个事务。多条路径、握手回复和重传都共用这个上限。
  if (attempts_ >= kSendBudget) {
    Fail(Reason::kProbeBudgetExhausted);
    co_return;
  }
  // 提交前扣一次尝试次数，即使底层发送失败也不会退回。
  ++attempts_;
  // 对端按协商后的 wire 识别事务，按 pair_id 找到自己的候选。
  auto packet =
      EncodeHandshakePacket({type, wire, token, pair.local.pair_id, value});
  // 池用本地 id 和 socket 验证归属。挂起期间，
  // 编码数组仍在本协程帧中。
  auto status =
      co_await pool.async_send(id, pair.socket, pair.check.peer(), packet);
  // 只有成功完成的发送计入 sent_packets，
  // 因此它可以小于 attempts_。
  if (status.ok()) {
    ++sent_packets;
    // 响应端以 ConfirmAck 发送成功为确认条件。挂起期间若已取消，
    // 就不再唤醒成功路径。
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
  // 取回 IO 强引用。即使池随后释放条目，本次发送仍可持有它到操作结束。
  auto io = Find(socket);
  // 旧事务编号、未登记端口、地址族不匹配都在提交前返回错误。
  if (!io || id != transaction_ ||
      to.host().family() != io->local().host().family()) {
    co_return base::InvalidArgumentError("unregistered candidate");
  }
  // packet 引用缓冲区描述符，载荷仍由调用者持有，等待期间不能改写。
  base::Datagram packet{{&bytes, 1}, to};
  // 在这里挂起等待底层发送结果。限频日志只影响输出，不改变返回状态。
  auto result = co_await io->async_send(packet);
  if (!result.status.ok()) {
    BASE_LOG_EVERY_N_SEC(Warning, 5,
                         "Punch send failed: tx={} socket={} error={}",
                         id.ToString(), socket.value, result.status.ToString());
  }
  // 原样返回底层状态，交给上层决定是否计入成功发送。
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
  // 先收集需要等待的事件。事件可以独立保存，无需为等待继续持有 Socket。
  std::vector<std::shared_ptr<base::coro::Event>> events;
  for (size_t i = 0; i < sockets_.size(); ++i) {
    const auto& entry = sockets_[i];
    // 获胜端口已交付，不能等业务释放。落选端口则要区分自建和借用。
    // 自建端口都要等。借用端口仅在池持有最后一份 IO 引用时才等。
    if (i + 1 != published.value &&
        (!entry.borrowed || entry.io.use_count() == 1)) {
      events.push_back(entry.io->closed_event());
    }
  }
  // 一定先释放池里的强引用，否则最后一份引用会阻止关闭事件触发。
  sockets_.clear();
  // 清空事务身份后，等待期间新的 Open 或 Attach 也无法入池。
  transaction_ = {};
  // 所有端口都已开始释放。逐个等待事件，不会把端口的关闭动作串行化。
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
