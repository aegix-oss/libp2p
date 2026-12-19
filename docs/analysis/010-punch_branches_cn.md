# 010 直连与打洞如何并行验证

上篇 [009 打洞算法](009-punch_algorithms_cn.md) · [源码学习目录](README.md) · 下篇 [011 通道交付](011-traversal_lifecycle_cn.md)

> **本篇先看什么**　把前两篇的直连和打洞放进同一个任务组。先跟直连获胜，再跟打洞获胜，分别记录何时停探测、何时停回复。

连接日志中已出现 `PunchCompleted`，为什么 UDP 还在发 Probe？沿一次普通打洞分别追踪反向批次、双向验证和最终确认。

## 1. 直连和打洞共用哪些资源？

![直连与打洞调用关系](figures/010-punch_branches-architecture.svg)

[Execute](../../p2p/agent/traversal_flow.cc#L258-L334) 创建共享的 `Context`，负责端口、截止时间、订阅和探测回调。`RunPunch` 才构造 [PunchContext](../../p2p/punch/punch_context.h)，补上信令、映射、NAT 与激活入口。直连只依赖前者。

### 1.1 哪些状态随 Agent、事务或单轮尝试保存？

![探测与回复任务组](figures/010-punch_branches.svg)

| 范围 | 对象 | 负责的工作 |
|---|---|---|
| 同一 Agent | `PunchListenerPool`、`SymPunchLock` | 缓存普通监听器，协调对称尝试 |
| 每笔事务 | `TraversalTask` 及其 `PunchConnector` | 保留候选、选择角色、按轮次保存收件槽 |
| 每轮 | `PunchInbox` | 分别保存选择请求、反向批次、结果与首次来源 |
| 每次尝试 | `PunchClient::Attempt` | 申请监听器、打开本地端口、准备反向请求 |

`PunchServer` 是 Connector 使用的响应逻辑。后台 `RunServer` 驱动的是监听池。对照 [任务构造](../../p2p/agent/traversal_task.cc#L64-L80) 和 [管理器服务](../../p2p/agent/traversal_task_manager.cc#L293-L296) 可看到这两种寿命的边界。

## 2. 两条路径如何同时探测？

[![直连与打洞如何并行选路](figures/010-flow.svg)](figures/010-flow.svg)

[查看大图](figures/010-flow.svg)

### 2.1 打洞分支失败，为什么直连还能继续？

[traversal_flow.cc · L258–334](../../p2p/agent/traversal_flow.cc#L258-L334)

```cpp
coro::Task<void> TraversalTask::Execute(coro::TaskGroup& replies) {
  // ...
  // 两条分支共用同一池和总期限，订阅回调把异步回复交给外层 replies。
  Context context(
      services.executor, pool, services.config.socket_options, services.budget,
      deadline, [this] { return live() && !selected_pair_index; }, allow,
      [&](SocketId socket) { Subscribe(socket, replies, allow); },
      [this](uint64_t pair_id) { return Probe(pair_id); });
  // ...
  if (!Transition(StateName::Negotiating)) {
    co_return;
  }
  // 先协商候选和角色，再启动下面的并发探测。
  co_await Negotiate();
  if (!live() || !Transition(StateName::Punching)) {
    co_return;
  }
  // ...
  // 这个组只管理主动探测。收包时派发的 Ack 由外层 replies 组继续处理。
  co_await coro::RunTaskGroup([&](coro::TaskGroup& probes) -> coro::Task<void> {
    for (auto& pair : candidate_pairs) {
      // 只有协商匹配且仍启用的 Host 才能启动探测。
      // 各任务通过编号重新查找候选。
      if (pair.enabled) {
        probes.Spawn(&DirectConnector::Probe, std::ref(context),
                     pair.local.pair_id);
      }
    }
    // 没有打洞方法时保留直连任务。已协商打洞却找不到 IPv4 则终止事务。
    if (decision.method != PunchMethod::None) {
      if (ip == services.config.local_ips.end()) {
        Fail(Reason::kInvalidCandidate);
        co_return;
      }
      // 把打洞也放进同一组。直连和映射路径共用 context、截止时间与取消条件。
      probes.Spawn(&TraversalTask::RunPunch, this, std::ref(context), *ip);
    }
    // 发起方等双向证据，响应方要继续探测到 ConfirmAck 发送成功。
    co_await (initiator ? verified : confirmed);
    // 先请求取消其余探测，再由 RunTaskGroup 等待子任务退出。
    probes.Cancel();
  });
  // 此时探测组已排空。只有事务发起方可以选路并发送 Confirm。
  if (initiator) {
    co_await Confirm(services.executor);
  }
}
```

[DirectConnector::Probe](../../p2p/direct/direct_connector.cc#L24-L30) 每隔 100 ms 重试。映射分支返回错误时，[RunPunch](../../p2p/agent/traversal_flow.cc#L237-L254) 检查是否还有启用的 Host。若有，保留直连机会。两条路径共享事务截止时间，不会因某一分支重试而延期。

## 3. 从申请监听器到反向探测完成

[![从选择监听器到反向批次完成](figures/010-sequence.svg)](figures/010-sequence.svg)

[查看大图](figures/010-sequence.svg)

[Attempt](../../p2p/punch/punch_client.cc#L9-L67) 先核对监听候选编号、类型、地址授权和事务状态，再开本地 Socket。预测改变远端地址时还要重新授权。首个 UDP Probe 和信令可能乱序，[005](005-punch_validator_cn.md) 解释了为什么提前记录的来源还不足以触发 Ack。

[punch_client.cc · L81–106](../../p2p/punch/punch_client.cc#L81-L106)

```cpp
coro::Task<FailureReason> PunchClient::RequestReverse(PunchContext& punch,
                                                      uint64_t pair_id,
                                                      Operation operation,
                                                      TraversalPayload request,
                                                      bool last_round) {
  // 先假定批次没有报错。这个变量只记录反向请求的结果，不表示路径已验证。
  FailureReason reason = FailureReason::kNone;
  co_await coro::RunTaskGroup([&](coro::TaskGroup& probes) -> coro::Task<void> {
    // 首包已在 Attempt 发出。重复探测与下面的信令等待并行，
    // 避免 UDP 丢包后停住。
    probes.Spawn(&PunchClient::RepeatProbes, std::ref(punch), pair_id);
    // 等待反向批次完成或出错，沿用整笔事务的截止时间。
    auto response = co_await punch.signaling.async_request(
        punch.core.executor, operation, std::move(request),
        punch.core.deadline);
    // 把应用层错误带回 Connector，
    // 由它决定是否针对 Busy 换编号重试。
    if (auto error = std::get_if<TraversalError>(&response)) {
      reason = error->reason;
    }
    // 错误时立即停探测。中间对称轮完成也要停，给下一轮的新端口让出时间。
    // 普通打洞和最后一轮成功时不主动取消，组会等到上层选路或取消。
    if (reason != FailureReason::kNone ||
        (!last_round && operation != Operation::SendPunchPacketCone)) {
      probes.Cancel();
    }
  });
  // 返回 kNone 只能说明这次批次没有报告错误。
  co_return reason;
}
```

`RepeatProbes` 每隔 100 ms 继续探测。RPC 失败或中间对称轮完成时取消这组子任务。普通打洞和最后一轮成功完成批次后仍可继续探测，直到上层取消。`PunchCompleted` 只说明反向批次结束，真正选择路径要看 UDP 证据。

## 4. 监听器何时重用，何时新建？

### 4.1 同一请求重传时，如何避免重复分配端口？

[punch_server.cc · L9–38](../../p2p/punch/punch_server.cc#L9-L38)

```cpp
bool PunchServer::Receive(PunchSignaling& signaling,
                          PunchInbox& inbox,
                          TraversalMessage message) {
  // 一轮有两个独立的槽。先选择监听器，再请求从这个监听器向对端发包。
  const bool selecting = message.type == Operation::SelectPunchListener;
  auto& slot = selecting ? inbox.selection : inbox.batch;
  if (!selecting) {
    // 反向请求必须与此前选中的监听器、方法和请求顺序相符。
    auto target = Target(inbox, message);
    if (!target) {
      // 先回错再退出，不写入槽位，也不唤醒正在等待有效请求的 Serve。
      signaling.Reply(message, TraversalError{Reason::kInvalidCandidate});
      return false;
    }
    // 仅首次收到有效批次时设置目标，重复包不能改变已经确定的目标。
    if (!slot.message) {
      inbox.target = *target;
    }
  }
  // 已有消息时检查是否为同一请求的重传。内容不一致时保留原请求。
  if (slot.message) {
    if (!IsRetry(*slot.message, message)) {
      return false;
    }
    // 原请求已完成就重放结果。仍在处理时只记一次重复，不再启动第二个批次。
    if (slot.result) {
      signaling.Reply(message, *slot.result);
    }
    return true;
  }
  // 先保存完整消息再唤醒。等待协程可能在 trigger 内立即恢复并读取它。
  slot.message = std::move(message);
  slot.ready.trigger();
  // 首次接收返回 false，调用方不会把它计入 duplicate_requests。
  return false;
}
```

[HandleMessage](../../p2p/punch/punch_connector.cc#L6-L66) 先定位轮次。在新选择占用槽位前检查池容量和对称锁。Busy 允许换编号重试，信令超时则重发原消息。`Receive` 对已有槽位调用 `IsRetry`，结果已缓存就重放，处理中不重复唤醒。反向批次还要通过 [Target](../../p2p/punch/punch_server.cc#L105-L144) 的操作类型、选择结果和请求顺序检查。

### 4.2 新事务能否借用上一笔事务的监听器？

[punch_listener.cc · L10–15](../../p2p/punch/punch_listener.cc#L10-L15)

```cpp
bool PunchListener::Reusable(base::IpAddress ip, base::Timestamp now) const {
  // 外部映射到期后，即使刚刚活动过也不能继续使用该公网地址。
  return (!mapping_expires || now < *mapping_expires) &&
         // Pending 还没有可用映射，Retiring 已退役。
         // 切换本地 IP 后也不能跨接口复用。
         state == State::Active && io->local().host() == ip &&
         // 两个时间窗满足其一即可。若选中已过 31 秒、活动只过 20 秒，仍能复用。
         (now - selected < base::TimeDelta::FromSeconds(30) ||
          now - activity < base::TimeDelta::FromSeconds(40));
}
```

`Active`、本地 IP 匹配、租约仍有效是复用前提。最近 30 秒选中过或最近 40 秒有活动即可。缓存上限 16，空池等待首个监听器或停止事件，非空时每 5 秒清理。对称轮强制新建，挂入事务池后 [Detach](../../p2p/punch/punch_server.cc#L46-L63)，避免其他事务改变端口序列。三种方法的参数和退避见 [009](009-punch_algorithms_cn.md)。

## 5. 多条路径都验证成功时，谁锁定最终路径？

[traversal_task.cc · L170–197](../../p2p/agent/traversal_task.cc#L170-L197)

```cpp
coro::Task<void> TraversalTask::Confirm(base::Executor& executor) {
  if (!live()) {
    co_return;
  }
  // 本次确认只生成一次随机值，后续重传必须沿用它。
  Challenge nonce;
  if (!base::FillSecureRandom(nonce.bytes).ok()) {
    LOGE("Confirmation nonce generation failed: tx={}", id.ToString());
    Fail(Reason::kSocketError);
    co_return;
  }
  // verified 事件只说明有候选通过。重新按本地顺序查找，
  // 处理多条路径同时就绪的情况。
  for (size_t i = 0; i < candidate_pairs.size(); ++i) {
    auto& pair = candidate_pairs[i];
    // Prepare 先预留路由并记下下标和 nonce。
    // 只有预留成功才开始发 Confirm。
    if (pair.enabled && pair.check.verified() && Prepare(i, nonce)) {
      // 重传始终使用这一对和同一 nonce，其他候选后来通过也不再换路。
      while (live() && !confirmed.triggered()) {
        co_await Send(pair, HandshakePacketType::Confirm, nonce);
        // 异步发送期间可能已收到 ConfirmAck。先查事件，
        // 避免多等一个重试周期。
        if (confirmed.triggered()) {
          break;
        }
        // 确认先到就立即继续，100 ms 先到则回到循环检查事务是否仍有效。
        co_await coro::anyOf(
            confirmed.get(),
            executor.WaitFor(base::TimeDelta::FromMilliseconds(100)));
      }
      // 离开已选路径的确认循环后直接结束，不能再尝试下一个候选。
      co_return;
    }
  }
}
```

同一时刻多个候选验证成功时，发起方按本地顺序选取。首次 [Prepare](../../p2p/agent/traversal_task.cc#L304-L325) 建立地址对路由，重复调用只接受原下标和原 nonce。每 100 ms 重发同一 Confirm，直至确认或事务截止。响应方在发送 ConfirmAck 前也要预留路由。

### 5.1 主动探测结束后，为什么要保留回复任务组？

[traversal_task.cc · L278–300](../../p2p/agent/traversal_task.cc#L278-L300)

```cpp
coro::Task<void> TraversalTask::Send(CandidatePair& pair,
                                     HandshakePacketType type,
                                     Challenge value) {
  // ...
  auto packet =
      EncodeHandshakePacket({type, wire, token, pair.local.pair_id, value});
  // 发送期间编码数组由当前协程帧保活。
  auto status =
      co_await pool.async_send(id, pair.socket, pair.check.peer(), packet);
  // 发送失败时不增加成功计数，也不靠这次发送宣告确认完成。
  if (status.ok()) {
    ++sent_packets;
    // 只允许响应端的 ConfirmAck 发送完成触发此路径。
    // 等待期间可能已经取消。
    if (type == HandshakePacketType::ConfirmAck && live()) {
      // 唤醒 Execute 中等待 confirmed 的响应方。
      // 发起方仍需实际收到匹配的回包。
      confirmed.trigger();
    }
  }
}
```

响应方本地成功发出 ConfirmAck 就可触发 `confirmed`，发起方则需要收到与选中路径、nonce 匹配的回包。因此 `probes` 停止后，外层 `replies` 仍需为握手服务。用 [RequestBoundaries、SharedListener、LostConfirm](../../tests/m3.cc) 分别观察重复请求、复用和确认丢失。

---

**读完自测**　为什么 PunchCompleted 到达后还要继续发 Probe？

上篇 [009 打洞算法](009-punch_algorithms_cn.md) · [源码学习目录](README.md) · 下篇 [011 通道交付](011-traversal_lifecycle_cn.md)
