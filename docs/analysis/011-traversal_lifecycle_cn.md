# 011 通道交付、取消与资源排空

上篇 [010 并发选路](010-punch_branches_cn.md) · [源码学习目录](README.md) · 下篇 [012 Agent 调度](012-agent_cn.md)

> **本篇先看什么**　先看成功路径 Run、Finish 和 Publish，再回到 PathReady 注入取消。最后观察已交付通道和共享端口何时分别关闭。

响应端已发出 ConfirmAck，应用却在 `PathReady` 回调中取消。这条路由会留下吗？先看事务如何决定能否发布，再看管理器何时删除活动记录。

## 1. 从预留路由到业务接管，通道由谁持有？

![任务、通道与关闭事件](figures/011-traversal_lifecycle-architecture.svg)

[TraversalTask](../../p2p/agent/traversal_flow.cc#L378-L418) 确定结果并持有待交付通道。[管理器](../../p2p/agent/traversal_task_manager.cc#L422-L445) 在任务执行与交付之间更新活动表、历史和统计。应用接管通道后自行安排关闭。

### 1.1 确认、交付和关闭分别发生在什么时候？

![预留与回滚](figures/011-traversal_lifecycle.svg)

| 观察点 | 已经成立 | 还需等待 |
|---|---|---|
| `Prepare` 成功 | 地址对路由已登记，`pending` 持有通道 | 握手确认，仍可能回滚 |
| `confirmed` 触发 | 本端满足对应角色的确认条件 | 回复组退出，最后一次状态检查 |
| `published` 为真 | 已决定成功，后续 `Fail` 无法改写 | `Finish` 调用 `Publish` 移交通道 |
| `async_close` 结束 | 该通道完成关闭 | 共享 IO 可能还有其他持有者 |

## 2. 确认完成后还能取消交付吗？

[![通道何时交付，何时回滚](figures/011-flow.svg)](figures/011-flow.svg)

[查看大图](figures/011-flow.svg)

### 2.1 在 PathReady 回调中调用 Cancel

[traversal_flow.cc · L378–395](../../p2p/agent/traversal_flow.cc#L378-L395)

```cpp
coro::Task<void> TraversalTask::Run() {
  // 任务提交后可能已被取消。未开始执行时也要走下面的统一终态判断。
  if (live()) {
    // 收包回调本身不能挂起，所有异步回复都归这个外层任务组管理。
    co_await coro::RunTaskGroup(
        [&](coro::TaskGroup& replies) -> coro::Task<void> {
          // 正常执行、中止事件和总截止时间三者竞争，任一结束都会撤销其余等待。
          co_await coro::anyOf(Execute(replies), aborted.get(),
                               services.executor.WaitUntil(deadline));
          // 先解除订阅，阻止新回复继续借用候选。再取消已有回复并等任务组排空。
          subscriptions.clear();
          replies.Cancel();
        });
  }
  // 只有本端已确认且仍存活才通知 PathReady。
  // 回调返回后还会再检查一次。
  published =
      confirmed.triggered() && live() && Transition(StateName::PathReady);
  if (!published) {
    // 未发布时用超时兜底。Fail 只写首个错误，不会覆盖回调写入的取消原因。
    Fail(Reason::kTimeout);
  }
}
```

[traversal_flow.cc · L53–58](../../p2p/agent/traversal_flow.cc#L53-L58)

```cpp
bool TraversalTask::Transition(StateName n) {
  // 状态回调同步执行，应用可在这里按本地事务 ID 调用 Cancel。
  if (services.cb.on_state_changed) {
    services.cb.on_state_changed(id, n);
  }
  // 必须读取回调之后的状态。若已取消、到期或发布，调用方不能继续推进。
  return live();
}
```

`Transition` 会在用户回调返回后再查 `live()`。此时管理器尚未删除活动记录，`Agent::Cancel(id)` 能找到任务。[Fail](../../p2p/agent/traversal_task.cc#L87-L99) 只记录第一个错误。因此 `CancelPublish` 场景中，回调写入的 `kCancelled` 不会被随后的 `kTimeout` 覆盖。回复协程借用了候选引用，所以先去掉可能继续派发回复的订阅，再取消并等待子任务。

## 3. 两种终态：移交通道或撤销路由

[traversal_task_manager.cc · L422–445](../../p2p/agent/traversal_task_manager.cc#L422-L445)

```cpp
coro::Task<void> TraversalTaskManager::Run(
    std::shared_ptr<TraversalTaskManager> self,
    Task task) {
  // 根协程按值持有 self 和 task。即使外部释放 Agent，
  // 管理器仍能完成清理。
  auto& s = *self;
  LOGI("Traversal started: tx={} role={} active={} timeout_ms={}",
       task->id.ToString(), task->initiator ? "initiator" : "responder",
       s.active.size(), s.config.connect_timeout.ToMilliseconds());
  // 等待握手结束、取消或超时。返回时已决定是否发布，成功或失败回调尚未执行。
  co_await task->Run();
  s.stats.sent_packets += task->sent_packets;
  // 在通知业务前移出活动表，避免回调中查询时仍把旧任务视为活动连接。
  std::erase(s.active, task);
  s.Prune();
  // 历史使用线上 wire。即使双发起仲裁替换了线上身份，也能拦住旧消息重传。
  s.history.push_back(
      {task->peer, task->wire, base::Clock::Get()->Now() + kLifetime});
  // 成功、取消和失败只计入其中一项。停止导致的中断与主动取消归入同一统计。
  if (task->published) {
    ++s.stats.succeeded;
  } else if (task->error == Reason::kCancelled ||
             task->error == Reason::kStopped) {
    ++s.stats.cancelled;
  } else {
    ++s.stats.failed;
  }
  // Finish 内调用终态回调并等待池排空。
  // 活动表为空并不表示这些工作已结束。
  co_await task->Finish();
  // 最后才减少任务数，停机等待者由 CheckDrained 判断是否可以恢复。
  s.FinishTask();
}
```

[traversal_flow.cc · L397–418](../../p2p/agent/traversal_flow.cc#L397-L418)

```cpp
coro::Task<void> TraversalTask::Finish() {
  // 默认空编号表示没有端口交给业务，失败时按普通落选资源处理。
  SocketId winner;
  if (published) {
    // 在 Publish 移动通道并调用用户代码前，先保存获胜端口的本地编号。
    winner = candidate_pairs[*selected_pair_index].socket;
    Publish();
  } else {
    // 失败时销毁尚未交付的通道，撤销预留路由并释放暂存数据。
    pending.reset();
    // 主动取消与 Agent 停止都报告 Cancelled，
    // 但失败回调仍收到具体原因。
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
    // 先广播最终状态，再通知失败。任务已从活动表移除，不能再次取消发布。
    Transition(cancelled ? StateName::Cancelled : StateName::Failed);
    services.cb.on_failed(id, error);
  }
  // 成功时跳过获胜端口。失败时等待需要由本事务关闭的全部端口。
  co_await pool.async_stop(winner);
}
```

成功时 [Publish](../../p2p/agent/traversal_flow.cc#L337-L376) 取获胜端口、实际对端、两端 NAT、耗时和关闭事件。`connection_method` 取自获胜候选的 `punch_method`，没有该字段就是 Direct。即便协商了对称方法，直连抢先完成仍会报告 Direct。安装补答处理器后，`pending` 移入结果，先通知 Succeeded，再调用成功回调。

失败时先重置 `pending`，路由随通道销毁撤销。`kStopped` 和 `kCancelled` 对应 Cancelled，其余失败对应 Failed。两个分支都要排空事务池，终态回调发生在排空完成之前。

## 4. Agent 停止后，谁回复重传的 Confirm？

[traversal_task.cc · L199–214](../../p2p/agent/traversal_task.cc#L199-L214)

```cpp
void TraversalTask::InstallReplay() {
  // 仅为已选路径安装补答。使用校验器最终锁定的地址，端口可能与初始候选不同。
  auto& pair = candidate_pairs[*selected_pair_index];
  auto io = pool.Find(pair.socket);
  auto replay = std::make_shared<ConfirmationReplay>();
  // 记录保存弱引用，避免为了等重传而使业务已经释放的 Socket 继续存活。
  replay->socket = io;
  replay->peer = pair.check.peer();
  // 把生成回复需要的字段按值保存。任务销毁后仍可核对重发的 Confirm。
  replay->ack = {HandshakePacketType::ConfirmAck, wire, token,
                 pair.local.pair_id, nonce_};
  // 只有响应端补发 ConfirmAck。过期后即便收到相同请求也不再补答。
  replay->responder = !initiator;
  replay->expires =
      base::Clock::Get()->Now() + base::TimeDelta::FromMilliseconds(30000);
  // 正常握手订阅已经撤销。短期处理器接手交付后到达的重复确认。
  auto subscription = io->RegisterPacketHandler(
      80, [replay](const auto& d) { return replay->Handle(d); });
  // 把订阅句柄移入 Expire。Socket 关闭或 30 秒到期时，
  // 协程释放订阅。
  io->executor().Spawn(ConfirmationReplay::Expire, &io->executor(),
                       std::move(subscription), io->closed_event());
}
```

假设 B 发出的 ConfirmAck 在途中丢失。B 可以先交付，A 则继续以同一随机值重发 Confirm。[ConfirmationReplay::Handle](../../p2p/agent/traversal_task.cc#L11-L54) 只在响应端补答，核对来源、事务、令牌、路径和确认值，两次补答至少间隔 50 ms。记录弱引用 Socket，实际发送期间临时保活。Socket 关闭或等待 30 秒后撤销订阅。

这与管理器的信令历史分开。历史阻止旧协商重新创建事务，补答处理器让已经交付的路径还能回复丢失的确认。

## 5. 从 Agent 停止到最后一个共享端口关闭

[traversal_task_manager.cc · L223–251](../../p2p/agent/traversal_task_manager.cc#L223-L251)

```cpp
void TraversalTaskManager::Shutdown() {
  // 重复停止直接返回，避免向同一组等待者重复发出中止通知。
  if (stopping) {
    return;
  }
  // 先关闭准入。后续 Fail 可能同步恢复协程并触发用户回调。
  stopping = true;
  running = false;
  LOGI("Agent stopping: active={} tasks={}", active.size(), tasks);
  // 复制活动表再遍历。被唤醒的任务可能从原表删除自己。
  auto pending = active;
  for (auto& task : pending) {
    task->Fail(Reason::kStopped);
  }
  // 退役缓存监听器并停止信令分发。已交付通道持有各自的 IO 引用。
  listeners.Stop();
  signals.Stop();
  // 外部传入的采集器可能仍由其他 Agent 使用，只停止自己创建的实例。
  if (owns_collector) {
    collector->Stop();
  }
  // 没有后台任务时可以立即完成。否则由最后一个 FinishTask 再次检查。
  CheckDrained();
}

coro::Task<void> TraversalTaskManager::Drain(
    std::shared_ptr<TraversalTaskManager> s) {
  // Drain 按值持有管理器，即使应用已释放 Agent，
  // 等待期间对象仍有效。
  s->Shutdown();
  if (s->owns_collector) {
    // 采集器有自己的停止事件，需要单独等它关闭临时探测端口。
    co_await s->collector->async_stop();
  }
  // 管理器的事务和监听服务全部退出后再清空回调，避免丢失最后的终态通知。
  co_await s->drained;
  s->cb = {};
}
```

`Shutdown` 先关闭准入，复制活动表后逐个中止，避免同步唤醒时遍历失效。监听池退役、信令停止，自建采集器由管理器停止，外部共享采集器由其所有者管理。`CheckDrained` 要求 `stopping && !tasks`。活动表为空时，后台监听池或事务清理仍可能运行。

直接使用 Agent 时，假设 C1 和 C2 共用同一监听端口。关闭并释放 C1 后立即等待底层关闭，仍存活的 C2 就会挡住后续代码。应先关闭并释放所有通道，再统一等待关闭事件。见 [SharedListener](../../tests/m3.cc#L597)。单个 PeerConn 则只需排空自己的通道和历次建连留下的关闭事件，见 [PeerConn::Drain](../../p2p/peer_conn.cc#L218-L228)。

## 6. 从故障现象找到测试用例和断点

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

---

**读完自测**　取消发生在 PathReady 回调里时，谁负责撤销已预留的路由？

上篇 [010 并发选路](010-punch_branches_cn.md) · [源码学习目录](README.md) · 下篇 [012 Agent 调度](012-agent_cn.md)
