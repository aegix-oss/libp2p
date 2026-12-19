# 009 从 Agent::Connect 到双端收发

[上篇 008](008-traversal_lifecycle_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 010](010-peer_conn_cn.md)

[双端示例](../../examples/p2p_punch/main.cc) 先释放两个 Agent，再开始业务收发。沿这个顺序，可以区分连接任务、管理器和已交付通道的寿命。按 PeerId 管理多条连接的入口见 [010](010-peer_conn_cn.md)。

## 1. 模块框架

![Agent 与管理器](figures/009-agent-architecture.svg)

[Agent](../../p2p/agent/agent.cc) 把 Start、Connect、Cancel 等操作转交给管理器。管理器持有配置、信令端点、监听池、共享预算和活动表。根协程按值持有管理器与任务，业务通道则继续持有获胜 Socket。

## 2. 从受理到能收发

![控制与数据通路](figures/009-agent.svg)

| 时刻 | 应用拿到了什么 | 此时能做什么 |
|---|---|---|
| `Connect` 成功返回 | 本地事务 ID | 关联日志，调用 Cancel |
| `PathReady` | 已预留路由的状态通知 | 在回调内作最后一次取消决定 |
| `on_traversal_succeeded` | 包含通道的 TraversalResult | 持有通道、启动接收、提交发送 |

## 3. 从调用方进入源码

```mermaid
sequenceDiagram
  participant P as Peer
  participant A as Agent
  participant M as TraversalTaskManager
  participant T as TraversalTask
  P->>A: SetCallbacks、Start、Connect
  A->>M: Connect
  M->>M: Launch 登记并通知 started
  M-->>P: 经 Agent 返回本地 ID
  M->>T: Run
  T-->>M: published 与 error
  M->>M: 移出活动表并记入历史
  M->>T: Finish
  T-->>P: 成功移交通道或通知失败
  P->>A: async_stop
  A->>M: Drain
```

### 3.1 在同一执行器上启动两端

[main.cc · L11–51](../../examples/p2p_punch/main.cc#L11-L51)

```cpp
void Peer::Open(base::Executor& e, unsigned number, base::IpAddress ip) {
  id.bytes[0] = std::byte(number);
  Config c;
  c.local_peer_id = id;
  c.local_ips = {ip};
  agent = Agent::Create(c, e);
}

bool Peer::Start(Peer& other, base::IpAddress ip) {
  Callbacks cb;
  cb.send_traversal_message = [this, &other](const PeerId& to,
                                             TraversalMessage m) {
    if (to == other.id) {
      other.agent->HandleTraversalMessage(id, std::move(m));
    }
  };
  cb.on_incoming = [&other](
                       PeerId from,
                       const NegotiateTraversal&) -> std::optional<ChannelId> {
    if (from != other.id) {
      return {};
    }
    return ChannelId{};
  };
  cb.allow_candidate = [ip, &other](PeerId peer, Address a) {
    return peer == other.id && a.host() == ip;
  };
  cb.on_failed = [this](TransactionId, FailureReason reason) {
    std::cerr << "Connection failed (" << int(reason) << ")\n";
    failed.trigger();
  };
  cb.on_traversal_succeeded = [this](TraversalResult r) {
    std::cout << r.local_address.ToString() << " -> "
              << r.remote_address.ToString() << "\n";
    closed = std::move(r.socket_closed);
    channel = std::move(r.channel);
    connected.trigger();
  };
  agent->SetCallbacks(std::move(cb));
  return agent->Start().ok();
}
```

示例直接在进程内转交信令，实际应用从已认证的传输取得远端身份。[Start](../../p2p/agent/traversal_task_manager.cc#L39-L115) 检查当前执行器、节点 ID、具体本机 IP、发送入口、候选授权和终态回调。仅启用打洞时需要 IPv4 与 STUN。未提供 `on_incoming` 时不会接受新的入站协商。

[traversal_task_manager.cc · L97–107](../../p2p/agent/traversal_task_manager.cc#L97-L107)

```cpp
  signals.Start([weak = weak_from_this()](SignalRoute route, PeerId peer,
                                          TraversalMessage m) {
    if (auto owner = weak.lock()) {
      owner->Receive(route, peer, std::move(m));
    }
  });
  running = true;
  if (c.enable_cone && has_ipv4 && !c.stun_servers.empty()) {
    ++tasks;
    executor.Spawn(&TraversalTaskManager::RunServer, shared_from_this());
  }
```

即使没有调用 Connect，启用普通打洞且有 IPv4 和 STUN 时也会启动 `RunServer` 驱动监听池。自建 NAT 采集器的启动条件单独检查，已有共享采集器则校验执行器、网络和本地 IP 是否兼容。

### 3.2 Connect 返回前登记了什么

[traversal_task_manager.cc · L145–173](../../p2p/agent/traversal_task_manager.cc#L145-L173)

```cpp
base::StatusOr<TransactionId> TraversalTaskManager::Connect(
    PeerId peer,
    const ConnectOptions& options) {
  if (!running || Find(peer) || Full()) {
    LOGD("Connect rejected: running={} active={}", running, active.size());
    return base::FailedPreconditionError("agent stopped or busy");
  }
  if (peer.empty() || peer == config.local_peer_id ||
      options.direct_candidates.size() > 4) {
    return base::InvalidArgumentError("invalid peer or candidates");
  }
  // Keep the local ID stable even when role arbitration changes the wire ID.
  auto id = GenerateTransactionId();
  if (!id.ok()) {
    LOGE("Transaction ID generation failed: {}", id.status().ToString());
    return id.status();
  }
  SessionToken token;
  auto status = base::FillSecureRandom(token.bytes);
  if (!status.ok()) {
    LOGE("Session initialization failed: {}", status.ToString());
    return status;
  }
  auto task = std::make_shared<TraversalTask>(peer, *id, token, Services());
  task->options = options;
  task->channel_id = options.channel_id;
  Launch(task);
  return *id;
}
```

[traversal_task_manager.cc · L283–291](../../p2p/agent/traversal_task_manager.cc#L283-L291)

```cpp
void TraversalTaskManager::Launch(Task task) {
  ++tasks;
  ++stats.started;
  active.push_back(task);
  if (cb.on_traversal_started) {
    cb.on_traversal_started(task->peer, task->id);
  }
  executor.Spawn(&TraversalTaskManager::Run, shared_from_this(), task);
}
```

`Launch` 先更新计数和活动表，触发 `on_traversal_started`，再提交根协程。这也是 PeerConn 能在终态到达前创建对端记录的原因。同时发起只替换线上身份，本地取消仍使用返回的 ID。

### 3.3 活动表为空为什么还会忙

[traversal_task_manager.cc · L266–279](../../p2p/agent/traversal_task_manager.cc#L266-L279)

```cpp
void TraversalTaskManager::Prune() {
  while (!history.empty() &&
         history.front().expires <= base::Clock::Get()->Now()) {
    history.pop_front();
  }
}

// Reserve a history slot for every active transaction to cover delayed
// duplicates.
bool TraversalTaskManager::Full() {
  Prune();
  return active.size() >= config.max_parallel_punches ||
         history.size() + active.size() >= kMaxHistory;
}
```

[管理器常量](../../p2p/agent/traversal_task_manager.h#L39-L40) 限制历史容量为 512，记录保存 30 秒。假设 511 条历史尚未过期，另有一笔活动事务，二者之和已经达到上限。该事务结束时从活动表转到历史表，总数仍是 512。即便此时活动数为零，也要等最早记录到期并被 `Prune` 移除。排查时还要检查运行状态、同一 Peer 是否已在活动表、并发上限是否已满。

### 3.4 跟踪成功和失败

在 [Manager::Run](../../p2p/agent/traversal_task_manager.cc#L422-L445) 的 `co_await task->Run()` 前后观察 `task->published`、`task->error`。管理器完成统计后进入 [Finish](../../p2p/agent/traversal_flow.cc#L397-L418)。成功结果在 `Publish` 移动，失败通过 `on_failed` 通知。回调给出的 ID 和本地 Connect 返回值对应。取消和超时的竞争见 [008](008-traversal_lifecycle_cn.md)。

### 3.5 释放 Agent 后继续收发

[main.cc · L76–111](../../examples/p2p_punch/main.cc#L76-L111)

```cpp
coro::Task<void> Run(base::Executor& e, int& exit_code) {
  base::IpAddress ip;
  ip.FromString("127.0.0.1");
  Peer a, b;
  a.Open(e, 1, ip);
  b.Open(e, 2, ip);
  if (a.Start(b, ip) && b.Start(a, ip) && a.agent->Connect(b.id).ok()) {
    // Either peer can fail before its counterpart receives an offer.
    co_await coro::anyOf(coro::allOf(a.connected.get(), b.connected.get()),
                         a.failed.get(), b.failed.get());
  }
  co_await coro::allOf(a.agent->async_stop(), b.agent->async_stop());
  a.agent.reset();
  b.agent.reset();
  if (a.channel && b.channel && a.Listen(b.id.bytes[0]) &&
      b.Listen(a.id.bytes[0])) {
    auto [sent_a, sent_b] = co_await coro::allOf(a.Send(), b.Send());
    // Only the receipt events cross the callback boundary. The borrowed
    // datagrams are consumed synchronously in Listen().
    co_await coro::anyOf(coro::allOf(a.received.get(), b.received.get()),
                         a.failed.get(), b.failed.get(),
                         e.WaitFor(base::TimeDelta::FromMilliseconds(500)));
    if (sent_a && sent_b && a.received.triggered() && b.received.triggered() &&
        !a.failed.triggered() && !b.failed.triggered()) {
      std::cout << "Both channels exchanged UDP data after Agent shutdown.\n";
      exit_code = 0;
    }
  }
  for (auto* peer : {&a, &b}) {
    if (peer->channel) {
      co_await peer->channel->async_close();
      co_await *peer->closed;
    }
  }
  e.Stop();
}
```

停机时等待两个 Agent 的清理，再释放句柄。成功分支使用此前保存的通道收发，最后先释放通道再等底层关闭。执行器一直保留到最后。`PeerConn` 会在自身停止流程里关闭所管理的通道，不能照搬这种寿命安排。

### 3.6 断点顺序

从仓库根目录按 [M3 构建说明](../m3_implementation.md) 构建后运行 `.\build\examples\Debug\p2p_punch_example.exe --debug`。按 `Launch → Select → Execute → Prepare → Finish → Peer::Listen` 跟踪。若协商已结束但未交付，先看 `check.verified()`，再看 `confirmed` 和 `PathReady`，最后检查终态回调是否移动保存了通道。

[上篇 008](008-traversal_lifecycle_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 010](010-peer_conn_cn.md)
