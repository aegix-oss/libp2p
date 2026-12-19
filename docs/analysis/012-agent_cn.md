# 012 从 Agent::Connect 到双端收发

上篇 [011 通道交付](011-traversal_lifecycle_cn.md) · [源码学习目录](README.md) · 下篇 [013 PeerConn](013-peer_conn_cn.md)

> **本篇先看什么**　把已经读过的 TraversalTask 当作一笔完整事务。沿 Connect、Launch、Run、FinishTask 看管理器如何接纳、统计和停止多笔事务。

[双端示例](../../examples/p2p_punch/main.cc) 先释放两个 Agent，再开始业务收发。沿这个顺序，可以区分连接任务、管理器和已交付通道的寿命。绑定单个远端参与者的入口见 [013](013-peer_conn_cn.md)。

## 1. Agent、管理器和通道各自活到什么时候？

![Agent 与管理器](figures/012-agent-architecture.svg)

[Agent](../../p2p/agent/agent.cc) 把 Start、Connect、Cancel 等操作转交给管理器。管理器持有配置、信令端点、监听池、共享预算和活动表。根协程按值持有管理器与任务，业务通道则继续持有获胜 Socket。

### 1.1 Connect 返回后，应用手里有什么？

![控制与数据通路](figures/012-agent.svg)

| 时刻 | 应用拿到了什么 | 此时能做什么 |
|---|---|---|
| `Connect` 成功返回 | 本地事务 ID | 关联日志，调用 Cancel |
| `PathReady` | 已预留路由的状态通知 | 在回调内作最后一次取消决定 |
| `on_traversal_succeeded` | 包含通道的 TraversalResult | 持有通道、启动接收、提交发送 |

## 2. 在一个执行器上启动两个 Agent

[![从 Connect 到结果回调与停机](figures/012-flow.svg)](figures/012-flow.svg)

[查看大图](figures/012-flow.svg)

### 2.1 示例如何转交信令并接收连接结果？

[main.cc · L11–51](../../examples/p2p_punch/main.cc#L11-L51)

```cpp
void Peer::Open(base::Executor& e, unsigned number, base::IpAddress ip) {
  // 示例用首字节区分两个本地节点。两个节点绑定同一回环 IP，端口分别分配。
  id.bytes[0] = std::byte(number);
  Config c;
  c.local_peer_id = id;
  c.local_ips = {ip};
  // 这里只创建句柄，等两端回调和信令转发都准备好才调用 Start。
  agent = Agent::Create(c, e);
}

bool Peer::Start(Peer& other, base::IpAddress ip) {
  Callbacks cb;
  // 在同一进程模拟信令传输。两个 Peer 必须活到所有转发回调结束。
  cb.send_traversal_message = [this, &other](const PeerId& to,
                                             TraversalMessage m) {
    if (to == other.id) {
      // 将本端身份作为接收方看到的来源。生产接入应从认证通路取得该身份。
      other.agent->HandleTraversalMessage(id, std::move(m));
    }
  };
  // 先判断是否接受这个节点发来的协商，再单独检查它提出的候选地址。
  cb.on_incoming = [&other](
                       PeerId from,
                       const NegotiateTraversal&) -> std::optional<ChannelId> {
    if (from != other.id) {
      // 空 optional 表示拒绝。
      // 下面的 ChannelId{} 则表示接受并由库分配编号。
      return {};
    }
    return ChannelId{};
  };
  // 只允许预期对端和示例回环地址，防止示例向其他地址探测。
  cb.allow_candidate = [ip, &other](PeerId peer, Address a) {
    return peer == other.id && a.host() == ip;
  };
  // 失败也要唤醒 Run，否则另一端可能一直等不到配对的成功事件。
  cb.on_failed = [this](TransactionId, FailureReason reason) {
    std::cerr << "Connection failed (" << int(reason) << ")\n";
    failed.trigger();
  };
  cb.on_traversal_succeeded = [this](TraversalResult r) {
    std::cout << r.local_address.ToString() << " -> "
              << r.remote_address.ToString() << "\n";
    // 先保存底层关闭事件和唯一通道句柄，再通知等待协程。回调返回后 r 将销毁。
    closed = std::move(r.socket_closed);
    channel = std::move(r.channel);
    connected.trigger();
  };
  // Start 会校验发送与结果回调，因此先把整个回调集合交给 Agent。
  agent->SetCallbacks(std::move(cb));
  return agent->Start().ok();
}
```

示例直接在进程内转交信令，实际应用从已认证的传输取得远端身份。[Start](../../p2p/agent/traversal_task_manager.cc#L39-L115) 检查当前执行器、节点 ID、具体本机 IP、发送入口、候选授权和终态回调。仅启用打洞时需要 IPv4 与 STUN。未提供 `on_incoming` 时不会接受新的入站协商。

[traversal_task_manager.cc · L39–115](../../p2p/agent/traversal_task_manager.cc#L39-L115)

```cpp
base::Status TraversalTaskManager::Start() {
  auto& c = config;
  // ...
  // 信令端点由管理器持有，回调只捕获弱引用，避免形成循环持有。
  signals.Start([weak = weak_from_this()](SignalRoute route, PeerId peer,
                                          TraversalMessage m) {
    // 投递到执行器的消息可能晚于停机。成功取得强引用后才访问管理器。
    if (auto owner = weak.lock()) {
      owner->Receive(route, peer, std::move(m));
    }
  });
  // 先安装消息入口，再开放连接准入。
  // 只有具备 IPv4 映射条件时才启动监听服务。
  running = true;
  if (c.enable_cone && has_ipv4 && !c.stun_servers.empty()) {
    // 后台服务也计入 tasks。先记账再调度，停机时才能等待它退出。
    ++tasks;
    executor.Spawn(&TraversalTaskManager::RunServer, shared_from_this());
  }
  // ...
  return {};
}
```

即使没有调用 Connect，启用普通打洞且有 IPv4 和 STUN 时也会启动 `RunServer` 驱动监听池。自建 NAT 采集器的启动条件单独检查，已有共享采集器则校验执行器、网络和本地 IP 是否兼容。

## 3. Connect 返回前，管理器登记了什么？

[traversal_task_manager.cc · L145–173](../../p2p/agent/traversal_task_manager.cc#L145-L173)

```cpp
base::StatusOr<TransactionId> TraversalTaskManager::Connect(
    PeerId peer,
    const ConnectOptions& options) {
  // 停止中、同一对端已有任务、并发或历史容量已满，都在创建事务前同步拒绝。
  if (!running || Find(peer) || Full()) {
    LOGD("Connect rejected: running={} active={}", running, active.size());
    return base::FailedPreconditionError("agent stopped or busy");
  }
  // 候选提示只用于排序，最多四项。这里还会拒绝空身份和连接自身。
  if (peer.empty() || peer == config.local_peer_id ||
      options.direct_candidates.size() > 4) {
    return base::InvalidArgumentError("invalid peer or candidates");
  }
  // 这个本地编号贯穿取消与终态回调。双发起时即使改用对端 wire，它也不变。
  auto id = GenerateTransactionId();
  if (!id.ok()) {
    LOGE("Transaction ID generation failed: {}", id.status().ToString());
    return id.status();
  }
  // 令牌随协商和 UDP 握手传递。生成失败就返回错误，此时尚未登记活动任务。
  SessionToken token;
  auto status = base::FillSecureRandom(token.bytes);
  if (!status.ok()) {
    LOGE("Session initialization failed: {}", status.ToString());
    return status;
  }
  // 任务保存独立选项和期望通道号，
  // 通过 Services 借用管理器持有的公共资源。
  auto task = std::make_shared<TraversalTask>(peer, *id, token, Services());
  task->options = options;
  task->channel_id = options.channel_id;
  // Launch 完成登记。返回 ID 表示已受理，
  // 之后还要等待成功或失败回调。
  Launch(task);
  return *id;
}
```

[traversal_task_manager.cc · L283–291](../../p2p/agent/traversal_task_manager.cc#L283-L291)

```cpp
void TraversalTaskManager::Launch(Task task) {
  // tasks 包括清理中的任务，started 是累计受理数，
  // active 只保存当前活动事务。
  ++tasks;
  ++stats.started;
  // 先登记再通知。即使回调立即请求取消，也能按本地 ID 找到这笔任务。
  active.push_back(task);
  if (cb.on_traversal_started) {
    // PeerConn 在这里登记本次事务并进入 Connecting，
    // 早于任何成功或失败回调。
    cb.on_traversal_started(task->peer, task->id);
  }
  // 根协程按值保留管理器和任务，避免异步收尾依赖调用者手中的 Agent 句柄。
  executor.Spawn(&TraversalTaskManager::Run, shared_from_this(), task);
}
```

`Launch` 先更新计数和活动表，触发 `on_traversal_started`，再提交根协程。这也是 PeerConn 能在终态到达前记住当前事务号的原因。同时发起只替换线上身份，本地取消仍使用返回的 ID。

### 3.1 活动表为空，为什么仍然提示忙？

[traversal_task_manager.cc · L266–279](../../p2p/agent/traversal_task_manager.cc#L266-L279)

```cpp
void TraversalTaskManager::Prune() {
  // 历史记录按写入顺序过期。队首尚未到期时，后面的记录也无需扫描。
  while (!history.empty() &&
         history.front().expires <= base::Clock::Get()->Now()) {
    history.pop_front();
  }
}

bool TraversalTaskManager::Full() {
  // 先清理到期记录，再判断是否有空间。保留存活记录可拦截迟到的协商重传。
  Prune();
  // 第一项限制同时执行的连接数。第二项为每笔活动事务预留一个未来的历史槽。
  return active.size() >= config.max_parallel_punches ||
         history.size() + active.size() >= kMaxHistory;
}
```

[管理器常量](../../p2p/agent/traversal_task_manager.h#L39-L40) 限制历史容量为 512，记录保存 30 秒。假设 511 条历史尚未过期，另有一笔活动事务，二者之和已经达到上限。该事务结束时从活动表转到历史表，总数仍是 512。即便此时活动数为零，也要等最早记录到期并被 `Prune` 移除。排查时还要检查运行状态、同一 Peer 是否已在活动表、并发上限是否已满。

### 3.2 从活动表移除到终态回调

在 [Manager::Run](../../p2p/agent/traversal_task_manager.cc#L422-L445) 的 `co_await task->Run()` 前后观察 `task->published`、`task->error`。管理器完成统计后进入 [Finish](../../p2p/agent/traversal_flow.cc#L397-L418)。成功结果在 `Publish` 移动，失败通过 `on_failed` 通知。回调给出的 ID 和本地 Connect 返回值对应。取消和超时的竞争见 [011](011-traversal_lifecycle_cn.md)。

## 4. 释放两个 Agent 后，谁继续收发 UDP 数据？

[main.cc · L76–111](../../examples/p2p_punch/main.cc#L76-L111)

```cpp
coro::Task<void> Run(base::Executor& e, int& exit_code) {
  base::IpAddress ip;
  ip.FromString("127.0.0.1");
  Peer a, b;
  // 两个节点共用执行器，但各自持有独立 Agent。
  // 只有 A 调用 Connect。
  a.Open(e, 1, ip);
  b.Open(e, 2, ip);
  // 先确认两端都已启动并且 A 的请求被受理，再等待异步结果。
  if (a.Start(b, ip) && b.Start(a, ip) && a.agent->Connect(b.id).ok()) {
    // 成功需要双方都连接。任一端失败就结束等待，另一端可能还没收到协商。
    co_await coro::anyOf(coro::allOf(a.connected.get(), b.connected.get()),
                         a.failed.get(), b.failed.get());
  }
  // 两端并行排空。等 async_stop 都完成后才释放句柄，
  // 避免仍有 Agent 回调。
  co_await coro::allOf(a.agent->async_stop(), b.agent->async_stop());
  a.agent.reset();
  b.agent.reset();
  // 通道由 Peer 保存，已经不依赖 Agent。
  // 先让两端都开始接收再并行发送。
  if (a.channel && b.channel && a.Listen(b.id.bytes[0]) &&
      b.Listen(a.id.bytes[0])) {
    auto [sent_a, sent_b] = co_await coro::allOf(a.Send(), b.Send());
    // 接收回调同步检查借用的数据报，只把完成事件交给这里。
    // 500 ms 限制业务等待。
    co_await coro::anyOf(coro::allOf(a.received.get(), b.received.get()),
                         a.failed.get(), b.failed.get(),
                         e.WaitFor(base::TimeDelta::FromMilliseconds(500)));
    // 发送成功不保证对端收到。还需两端都收到预期内容，且没有失败事件。
    if (sent_a && sent_b && a.received.triggered() && b.received.triggered() &&
        !a.failed.triggered() && !b.failed.triggered()) {
      std::cout << "Both channels exchanged UDP data after Agent shutdown.\n";
      exit_code = 0;
    }
  }
  // 示例两端使用独立端口。若多条通道共享同一监听器，应先全关通道再统一等端口。
  for (auto* peer : {&a, &b}) {
    if (peer->channel) {
      // 先等通道关闭，再等底层 Socket 的关闭事件。此时执行器仍要运行。
      co_await peer->channel->async_close();
      co_await *peer->closed;
    }
  }
  // 所有异步清理都完成后才能停止执行器。
  e.Stop();
}
```

停机时等待两个 Agent 的清理，再释放句柄。成功分支使用此前保存的通道收发，最后先释放通道再等底层关闭。执行器一直保留到最后。`PeerConn` 会在自身停止流程里关闭该实例持有的通道，不能照搬这种寿命安排。

### 4.1 用断点核对从受理到收发的顺序

从仓库根目录按 [M3 构建说明](../m3_implementation.md) 构建后运行 `.\build\examples\Debug\p2p_punch_example.exe --debug`。按 `Launch → Select → Execute → Prepare → Finish → Peer::Listen` 跟踪。若协商已结束但未交付，先看 `check.verified()`，再看 `confirmed` 和 `PathReady`，最后检查终态回调是否移动保存了通道。

---

**读完自测**　Agent 已释放，为什么示例仍可双向收发？

上篇 [011 通道交付](011-traversal_lifecycle_cn.md) · [源码学习目录](README.md) · 下篇 [013 PeerConn](013-peer_conn_cn.md)
