# 008 通道交付、取消与资源排空

[上篇 007](007-punch_branches_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 009](009-agent_cn.md)

响应端已发出 ConfirmAck，应用却在 `PathReady` 回调中取消。这条路由会留下吗？先看事务如何决定能否发布，再看管理器何时删除活动记录。

## 1. 模块框架

![任务、通道与关闭事件](figures/008-traversal_lifecycle-architecture.svg)

[TraversalTask](../../p2p/agent/traversal_flow.cc#L378-L418) 确定结果并持有待交付通道。[管理器](../../p2p/agent/traversal_task_manager.cc#L422-L445) 在任务执行与交付之间更新活动表、历史和统计。应用接管通道后自行安排关闭。

## 2. 区分确认、交付和关闭

![预留与回滚](figures/008-traversal_lifecycle.svg)

| 观察点 | 已经成立 | 还需等待 |
|---|---|---|
| `Prepare` 成功 | 地址对路由已登记，`pending` 持有通道 | 握手确认，仍可能回滚 |
| `confirmed` 触发 | 本端满足对应角色的确认条件 | 回复组退出，最后一次状态检查 |
| `published` 为真 | 已决定成功，后续 `Fail` 无法改写 | `Finish` 调用 `Publish` 移交通道 |
| `async_close` 结束 | 该通道完成关闭 | 共享 IO 可能还有其他持有者 |

## 3. 从调用方进入源码

```mermaid
flowchart TD
  A[Task::Run] --> B[Execute / aborted / deadline]
  B --> C[注销订阅并排空 replies]
  C --> D{confirmed 且 live 且 PathReady 后仍存活}
  D -->|是| E[published 为真]
  D -->|否| F[保留首个错误或记超时]
  E --> M[Manager::Run 移出 active 并更新统计]
  F --> M
  M --> T[Task::Finish]
  T -->|成功| P[InstallReplay 并移动通道]
  T -->|失败| Q[释放 pending 并报告原因]
  P --> S[pool.async_stop]
  Q --> S
  S --> Z[Manager::FinishTask]
```

### 3.1 在 PathReady 回调里取消

[traversal_flow.cc · L378–395](../../p2p/agent/traversal_flow.cc#L378-L395)

```cpp
coro::Task<void> TraversalTask::Run() {
  if (live()) {
    // A packet callback cannot suspend. Its replies are children of this
    // transaction. Detach callbacks before draining the last borrowed pair.
    co_await coro::RunTaskGroup(
        [&](coro::TaskGroup& replies) -> coro::Task<void> {
          co_await coro::anyOf(Execute(replies), aborted.get(),
                               services.executor.WaitUntil(deadline));
          subscriptions.clear();
          replies.Cancel();
        });
  }
  published =
      confirmed.triggered() && live() && Transition(StateName::PathReady);
  if (!published) {
    Fail(Reason::kTimeout);
  }
}
```

[traversal_flow.cc · L53–58](../../p2p/agent/traversal_flow.cc#L53-L58)

```cpp
bool TraversalTask::Transition(StateName n) {
  if (services.cb.on_state_changed) {
    services.cb.on_state_changed(id, n);
  }
  return live();
}
```

`Transition` 会在用户回调返回后再查 `live()`。此时管理器尚未删除活动记录，`Agent::Cancel(id)` 能找到任务。[Fail](../../p2p/agent/traversal_task.cc#L87-L99) 只记录第一个错误。因此 `CancelPublish` 场景中，回调写入的 `kCancelled` 不会被随后的 `kTimeout` 覆盖。回复协程借用了候选引用，所以先去掉可能继续派发回复的订阅，再取消并等待子任务。

### 3.2 谁负责移动通道

[traversal_task_manager.cc · L422–445](../../p2p/agent/traversal_task_manager.cc#L422-L445)

```cpp
coro::Task<void> TraversalTaskManager::Run(
    std::shared_ptr<TraversalTaskManager> self,
    Task task) {
  auto& s = *self;
  LOGI("Traversal started: tx={} role={} active={} timeout_ms={}",
       task->id.ToString(), task->initiator ? "initiator" : "responder",
       s.active.size(), s.config.connect_timeout.ToMilliseconds());
  co_await task->Run();
  s.stats.sent_packets += task->sent_packets;
  std::erase(s.active, task);
  s.Prune();
  s.history.push_back(
      {task->peer, task->wire, base::Clock::Get()->Now() + kLifetime});
  if (task->published) {
    ++s.stats.succeeded;
  } else if (task->error == Reason::kCancelled ||
             task->error == Reason::kStopped) {
    ++s.stats.cancelled;
  } else {
    ++s.stats.failed;
  }
  co_await task->Finish();
  s.FinishTask();
}
```

[traversal_flow.cc · L397–418](../../p2p/agent/traversal_flow.cc#L397-L418)

```cpp
coro::Task<void> TraversalTask::Finish() {
  SocketId winner;
  if (published) {
    winner = candidate_pairs[*selected_pair_index].socket;
    Publish();
  } else {
    pending.reset();
    bool cancelled = error == Reason::kCancelled || error == Reason::kStopped;
    if (cancelled) {
      LOGI("Traversal cancelled: tx={} reason={}", id.ToString(),
           FailureName(error));
    } else {
      LOGW("Traversal failed: tx={} role={} reason={} elapsed_ms={} sent={}",
           id.ToString(), initiator ? "initiator" : "responder",
           FailureName(error),
           (base::Clock::Get()->Now() - start).ToMilliseconds(), sent_packets);
    }
    Transition(cancelled ? StateName::Cancelled : StateName::Failed);
    services.cb.on_failed(id, error);
  }
  co_await pool.async_stop(winner);
}
```

成功时 [Publish](../../p2p/agent/traversal_flow.cc#L337-L376) 取获胜端口、实际对端、两端 NAT、耗时和关闭事件。`connection_method` 取自获胜候选的 `punch_method`，没有该字段就是 Direct。即便协商了对称方法，直连抢先完成仍会报告 Direct。安装补答处理器后，`pending` 移入结果，先通知 Succeeded，再调用成功回调。

失败时先重置 `pending`，路由随通道销毁撤销。`kStopped` 和 `kCancelled` 对应 Cancelled，其余失败对应 Failed。两个分支都要排空事务池，终态回调发生在排空完成之前。

### 3.3 Agent 停止后谁补发 ConfirmAck

[traversal_task.cc · L199–214](../../p2p/agent/traversal_task.cc#L199-L214)

```cpp
void TraversalTask::InstallReplay() {
  auto& pair = candidate_pairs[*selected_pair_index];
  auto io = pool.Find(pair.socket);
  auto replay = std::make_shared<ConfirmationReplay>();
  replay->socket = io;
  replay->peer = pair.check.peer();
  replay->ack = {HandshakePacketType::ConfirmAck, wire, token,
                 pair.local.pair_id, nonce_};
  replay->responder = !initiator;
  replay->expires =
      base::Clock::Get()->Now() + base::TimeDelta::FromMilliseconds(30000);
  auto subscription = io->RegisterPacketHandler(
      80, [replay](const auto& d) { return replay->Handle(d); });
  io->executor().Spawn(ConfirmationReplay::Expire, &io->executor(),
                       std::move(subscription), io->closed_event());
}
```

假设 B 发出的 ConfirmAck 在途中丢失。B 可以先交付，A 则继续以同一随机值重发 Confirm。[ConfirmationReplay::Handle](../../p2p/agent/traversal_task.cc#L11-L54) 只在响应端补答，核对来源、事务、令牌、路径和确认值，两次补答至少间隔 50 ms。记录弱引用 Socket，实际发送期间临时保活。Socket 关闭或等待 30 秒后撤销订阅。

这与管理器的信令历史分开。历史阻止旧协商重新创建事务，补答处理器让已经交付的路径还能回复丢失的确认。

### 3.4 为什么 Agent 已停止，端口仍未关闭

[traversal_task_manager.cc · L223–251](../../p2p/agent/traversal_task_manager.cc#L223-L251)

```cpp
void TraversalTaskManager::Shutdown() {
  if (stopping) {
    return;
  }
  stopping = true;
  running = false;
  LOGI("Agent stopping: active={} tasks={}", active.size(), tasks);
  auto pending = active;
  for (auto& task : pending) {
    task->Fail(Reason::kStopped);
  }
  listeners.Stop();
  signals.Stop();
  if (owns_collector) {
    collector->Stop();
  }
  CheckDrained();
}

// Keep the manager alive even if the caller has already released the Agent.
coro::Task<void> TraversalTaskManager::Drain(
    std::shared_ptr<TraversalTaskManager> s) {
  s->Shutdown();
  if (s->owns_collector) {
    co_await s->collector->async_stop();
  }
  co_await s->drained;
  s->cb = {};
}
```

`Shutdown` 先关闭准入，复制活动表后逐个中止，避免同步唤醒时遍历失效。监听池退役、信令停止，自建采集器由管理器停止，外部共享采集器由其所有者管理。`CheckDrained` 要求 `stopping && !tasks`。活动表为空时，后台监听池或事务清理仍可能运行。

假设 C1 和 C2 共用同一监听端口。关闭并释放 C1 后立即等待底层关闭，仍存活的 C2 就会挡住后续代码。应先关闭并释放所有通道，再统一等待关闭事件。对照 [SharedListener](../../tests/m3.cc#L597) 与 [PeerConn::Drain](../../p2p/peer_conn.cc#L226-L238)。

### 3.5 按应用观察到的症状选择测试

```powershell
ctest --test-dir build -C RelWithDebInfo -R '^p2p_m3$' -V
ctest --test-dir build -C RelWithDebInfo -R '^p2p_peer_conn$' --output-on-failure
```

[测试入口](../../tests/m3.cc) 按顺序运行多个场景。控制台的 `case` 数字对应 [Case 枚举](../../tests/m3.h) 的值。上述第一条命令执行整个测试程序，不能用 CTest 的名称匹配单独选择某一个枚举值。

| 想确认的问题 | 场景 | 建议断点或观测值 |
|---|---|---|
| 截断包、地址变更 | Codec | DecodeHandshakePacket、OnProbe、OnAck |
| 池归属和关闭 | PoolLifecycle | async_stop 前后的两个关闭事件 |
| STUN 期间并发取消 | DrainDuringGather | 第一笔 kCancelled，另一笔 kStopped |
| 常规连通与回退 | Direct、IPv6、Fallback、Cone | pair_id、方法、地址族与本地 STUN 请求数 |
| 重试与双方同时发起 | DualStackRetry、Simultaneous | offers、角色、终态 ID |
| 授权或外部发送失败 | Denied、Signaling | kUnauthorizedPeer、kSignalingFailed |
| 无应答、单向或错误令牌 | Timeout、OneWay、WrongToken | 比较最后到达的协议阶段 |
| 退出竞争 | Cancel、Stop、CancelPublish | error、published、终态回调次数 |
| 最后一轮丢包 | LostConfirm | 两个中继计数及早到包交付次数 |

这些测试的证据限于本地回环和可控故障注入。跨主机、真实 NAT、外部信令延迟及平台差异需要独立验证。

[上篇 007](007-punch_branches_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 009](009-agent_cn.md)
