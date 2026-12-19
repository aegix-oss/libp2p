# 007 直连与打洞如何并行验证

[上篇 006](006-traversal_signaling_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 008](008-traversal_lifecycle_cn.md)

连接日志中已出现 `PunchCompleted`，为什么 UDP 还在发 Probe？沿一次普通打洞分别追踪反向批次、双向验证和最终确认。

## 1. 模块框架

![直连与打洞调用关系](figures/007-punch_branches-architecture.svg)

[Execute](../../p2p/agent/traversal_flow.cc#L258-L334) 创建共享的 `Context`，负责端口、截止时间、订阅和探测回调。`RunPunch` 才构造 [PunchContext](../../p2p/punch/punch_context.h)，补上信令、映射、NAT 与激活入口。直连只依赖前者。

## 2. 谁拥有哪一份状态

![探测与回复任务组](figures/007-punch_branches.svg)

| 范围 | 对象 | 负责的工作 |
|---|---|---|
| 同一 Agent | `PunchListenerPool`、`SymPunchLock` | 缓存普通监听器，协调对称尝试 |
| 每笔事务 | `TraversalTask` 及其 `PunchConnector` | 保留候选、选择角色、按轮次保存收件槽 |
| 每轮 | `PunchInbox` | 分别保存选择请求、反向批次、结果与首次来源 |
| 每次尝试 | `PunchClient::Attempt` | 申请监听器、打开本地端口、准备反向请求 |

`PunchServer` 是 Connector 使用的响应逻辑。后台 `RunServer` 驱动的是监听池。对照 [任务构造](../../p2p/agent/traversal_task.cc#L64-L80) 和 [管理器服务](../../p2p/agent/traversal_task_manager.cc#L293-L296) 可看到这两种寿命的边界。

## 3. 从调用方进入源码

```mermaid
flowchart TD
  R[TraversalTask::Run · replies] --> E[Execute · probes]
  E --> D[每个有效 Host 启动 DirectConnector::Probe]
  E --> P[RunPunch → PunchConnector::Connect]
  P --> C[主动端 Attempt]
  P --> S[响应端 Serve]
  D --> V[同一套 ConnectivityCheck]
  C --> V
  S --> V
  V --> A[发起方 verified 后取消 probes 并 Confirm]
  V --> B[响应方发出 ConfirmAck 后取消 probes]
  A --> X[清除订阅并排空 replies]
  B --> X
```

### 3.1 一个分支失败为何仍能成功

[traversal_flow.cc · L313–334](../../p2p/agent/traversal_flow.cc#L313-L334)

```cpp
  co_await coro::RunTaskGroup([&](coro::TaskGroup& probes) -> coro::Task<void> {
    for (auto& pair : candidate_pairs) {
      if (pair.enabled) {
        probes.Spawn(&DirectConnector::Probe, std::ref(context),
                     pair.local.pair_id);
      }
    }
    if (decision.method != PunchMethod::None) {
      // A negotiated punch requires the local IPv4 mapping capability.
      if (ip == services.config.local_ips.end()) {
        Fail(Reason::kInvalidCandidate);
        co_return;
      }
      probes.Spawn(&TraversalTask::RunPunch, this, std::ref(context), *ip);
    }
    co_await (initiator ? verified : confirmed);
    probes.Cancel();
  });
  if (initiator) {
    co_await Confirm(services.executor);
  }
}
```

[DirectConnector::Probe](../../p2p/direct/direct_connector.cc#L24-L30) 每隔 100 ms 重试。映射分支返回错误时，[RunPunch](../../p2p/agent/traversal_flow.cc#L237-L254) 检查是否还有启用的 Host。若有，保留直连机会。两条路径共享事务截止时间，不会因某一分支重试而延期。

### 3.2 从申请监听器到第一份 UDP 包

```mermaid
sequenceDiagram
  participant C as PunchClient
  participant S as PunchServer
  participant L as PunchListenerPool
  C->>S: SelectPunchListener
  S->>L: Acquire
  L-->>S: listener
  S->>S: AttachSocket 并订阅
  S-->>C: ListenerSelected
  C->>C: OpenSocket、ResolveMapping、Activate
  C->>S: UDP Probe
  C->>S: 信令请求反向批次
  S->>S: Target、授权、Activate
  S-->>C: UDP Probe
  S-->>C: PunchCompleted
```

[Attempt](../../p2p/punch/punch_client.cc#L9-L67) 先核对监听候选编号、类型、地址授权和事务状态，再开本地 Socket。预测改变远端地址时还要重新授权。首个 UDP Probe 和信令可能乱序，[005](005-punch_validator_cn.md) 解释了为什么提前记录的来源还不足以触发 Ack。

[punch_client.cc · L86–106](../../p2p/punch/punch_client.cc#L86-L106)

```cpp
  FailureReason reason = FailureReason::kNone;
  co_await coro::RunTaskGroup([&](coro::TaskGroup& probes) -> coro::Task<void> {
    probes.Spawn(&PunchClient::RepeatProbes, std::ref(punch), pair_id);
    auto response = co_await punch.signaling.async_request(
        punch.core.executor, operation, std::move(request),
        punch.core.deadline);
    if (auto error = std::get_if<TraversalError>(&response)) {
      reason = error->reason;
    }
    // Keep ordinary probes alive for the full window owned by the connector.
    // A completed intermediate symmetric batch can advance immediately.
    if (reason != FailureReason::kNone ||
        (!last_round && operation != Operation::SendPunchPacketCone)) {
      probes.Cancel();
    }
    // A successful RPC only confirms batch completion. Leave final retries
    // running until the parent observes UDP verification or cancels this
    // attempt.
  });
  co_return reason;
}
```

`RepeatProbes` 每隔 100 ms 继续探测。RPC 失败或中间对称轮完成时取消这组子任务。普通打洞和最后一轮成功完成批次后仍可继续探测，直到上层取消。`PunchCompleted` 只说明反向批次结束，真正选择路径要看 UDP 证据。

### 3.3 重传、Busy 和跨事务复用

[punch_server.cc · L9–38](../../p2p/punch/punch_server.cc#L9-L38)

```cpp
bool PunchServer::Receive(PunchSignaling& signaling,
                          PunchInbox& inbox,
                          TraversalMessage message) {
  const bool selecting = message.type == Operation::SelectPunchListener;
  auto& slot = selecting ? inbox.selection : inbox.batch;
  // Selection routing was checked by the connector before reserving a lock.
  if (!selecting) {
    auto target = Target(inbox, message);
    if (!target) {
      signaling.Reply(message, TraversalError{Reason::kInvalidCandidate});
      return false;
    }
    if (!slot.message) {
      inbox.target = *target;
    }
  }
  if (slot.message) {
    // A duplicate may replay a result, but must never wake Serve twice.
    if (!IsRetry(*slot.message, message)) {
      return false;
    }
    if (slot.result) {
      signaling.Reply(message, *slot.result);
    }
    return true;
  }
  slot.message = std::move(message);
  slot.ready.trigger();
  return false;
}
```

[HandleMessage](../../p2p/punch/punch_connector.cc#L6-L66) 先定位轮次。在新选择占用槽位前检查池容量和对称锁。Busy 允许换编号重试，信令超时则重发原消息。`Receive` 对已有槽位调用 `IsRetry`，结果已缓存就重放，处理中不重复唤醒。反向批次还要通过 [Target](../../p2p/punch/punch_server.cc#L105-L144) 的操作类型、选择结果和请求顺序检查。

[punch_listener.cc · L10–15](../../p2p/punch/punch_listener.cc#L10-L15)

```cpp
bool PunchListener::Reusable(base::IpAddress ip, base::Timestamp now) const {
  return (!mapping_expires || now < *mapping_expires) &&
         state == State::Active && io->local().host() == ip &&
         (now - selected < base::TimeDelta::FromSeconds(30) ||
          now - activity < base::TimeDelta::FromSeconds(40));
}
```

`Active`、本地 IP 匹配、租约仍有效是复用前提。最近 30 秒选中过或最近 40 秒有活动即可。缓存上限 16，空池等待首个监听器或停止事件，非空时每 5 秒清理。对称轮强制新建，挂入事务池后 [Detach](../../p2p/punch/punch_server.cc#L46-L63)，避免其他事务改变端口序列。三种方法的参数和退避见 [011](011-punch_algorithms_cn.md)。

### 3.4 谁锁定路径

[traversal_task.cc · L181–197](../../p2p/agent/traversal_task.cc#L181-L197)

```cpp
  for (size_t i = 0; i < candidate_pairs.size(); ++i) {
    auto& pair = candidate_pairs[i];
    if (pair.enabled && pair.check.verified() && Prepare(i, nonce)) {
      // Lock the route and nonce across retries, even if another pair verifies.
      while (live() && !confirmed.triggered()) {
        co_await Send(pair, HandshakePacketType::Confirm, nonce);
        if (confirmed.triggered()) {
          break;
        }
        co_await coro::anyOf(
            confirmed.get(),
            executor.WaitFor(base::TimeDelta::FromMilliseconds(100)));
      }
      co_return;
    }
  }
}
```

同一时刻多个候选验证成功时，发起方按本地顺序选取。首次 [Prepare](../../p2p/agent/traversal_task.cc#L304-L325) 建立地址对路由，重复调用只接受原下标和原 nonce。每 100 ms 重发同一 Confirm，直至确认或事务截止。响应方在发送 ConfirmAck 前也要预留路由。

### 3.5 为什么还要保留 replies

[traversal_task.cc · L294–300](../../p2p/agent/traversal_task.cc#L294-L300)

```cpp
  if (status.ok()) {
    ++sent_packets;
    if (type == HandshakePacketType::ConfirmAck && live()) {
      confirmed.trigger();
    }
  }
}
```

响应方本地成功发出 ConfirmAck 就可触发 `confirmed`，发起方则需要收到与选中路径、nonce 匹配的回包。因此 `probes` 停止后，外层 `replies` 仍需为握手服务。用 [RequestBoundaries、SharedListener、LostConfirm](../../tests/m3.cc) 分别观察重复请求、复用和确认丢失。

[上篇 006](006-traversal_signaling_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 008](008-traversal_lifecycle_cn.md)
