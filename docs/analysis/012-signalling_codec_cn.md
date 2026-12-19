# 012 Signalling 字节编解码与消息路由

[上篇 011](011-punch_algorithms_cn.md) · [M3 学习目录](../m3_implementation.md)

`ReceiveFrame` 返回 true 之后，为什么发起方还可能超时？从一条协商应答经过的三个检查点看，帧格式、身份路由和等待中的请求分别由谁判断。

## 1. 模块框架

```mermaid
flowchart TD
  A[TraversalMessage] --> B{发送接口}
  B -->|SetSender| C[应用传递结构化消息]
  B -->|SetFrameSender| D[EncodeSignal]
  D --> E[应用传递一帧字节]
  E --> F[ReceiveFrame 与 DecodeSignal]
  C --> G[Receive 与 ClassifySignal]
  F --> G
  G --> H[Executor::Post]
  H --> I[Manager::Receive]
  I --> J[Select / Task::Receive]
  J --> K[Deliver 或 HandleMessage]
```

[Signalling](../../p2p/signalling/signalling.cc) 是 Agent 的收发端点。[PunchSignaling](../../p2p/signalling/signalling.h) 为单笔事务关联请求和应答。`SetSender`、`SetFrameSender` 互相替换。两种接入都由应用负责传输和身份认证，接收参数 `peer` 来自已认证通路。

## 2. 信令帧和 UDP 控制包

[消息定义](../../p2p/signalling/messages.h) 描述双方交换的结构。字节接口有独立的变长编码，和 [005 的 66 字节 UDP 报文](005-punch_validator_cn.md) 走不同入口。

[codec.cc · L228–238](../../p2p/signalling/codec.cc#L228-L238)

```cpp
  bool Message(TraversalMessage& m) {
    uint32_t magic = 0x50325001;
    return Number(magic) && magic == 0x50325001 &&
           Enum(m.type, Operation::SendPunchPacketBothEasySym) &&
           Enum(m.kind, MessageKind::Response) && Id(m.transaction_id) &&
           Number(m.request_id) && Id(m.session_token) && Id(m.local_peer) &&
           Id(m.remote_peer) && !m.local_peer.empty() &&
           !m.remote_peer.empty() && m.local_peer != m.remote_peer &&
           !m.transaction_id.empty() && m.request_id &&
           !m.session_token.empty() && Body(m);
  }
```

按顺序写入标识 `50 32 50 01`、操作、方向、事务 ID、请求号、令牌、发端 ID、收端 ID 和载荷。`Number` 按大端序处理无符号整数，`Enum` 检查枚举范围。`Body` 按操作和方向选择载荷。候选列表最多两项，帧上限 1024 字节。解码必须消耗整帧，应用使用流式传输时需要先切分消息边界。

## 3. 从调用方进入源码

### 3.1 收到完整帧后怎样分发

[signalling.cc · L74–104](../../p2p/signalling/signalling.cc#L74-L104)

```cpp
bool Signalling::ReceiveFrame(PeerId peer, std::span<const std::byte> frame) {
  if (!dispatch_context_ || !dispatch_context_->dispatch ||
      dispatch_context_->pending_messages >= 128) {
    return false;
  }
  auto message = DecodeSignal(frame);
  if (!message || ClassifySignal(local_, peer, *message) == SignalRoute::Drop) {
    return false;
  }
  Receive(peer, std::move(*message));
  return true;
}

void Signalling::Receive(PeerId peer, TraversalMessage message) {
  if (!dispatch_context_ || !dispatch_context_->dispatch ||
      dispatch_context_->pending_messages >= 128) {
    return;
  }
  auto route = ClassifySignal(local_, peer, message);
  if (route == SignalRoute::Drop) {
    return;
  }
  ++dispatch_context_->pending_messages;
  executor_.Post([weak = std::weak_ptr<DispatchContext>(dispatch_context_),
                  route, peer, message = std::move(message)]() mutable {
    if (auto context = weak.lock()) {
      --context->pending_messages;
      context->dispatch(route, peer, std::move(message));
    }
  });
}
```

`ReceiveFrame` 在解码前检查端点和队列容量。`ClassifySignal` 要求发端与认证身份相符、收端为本机、双方不同，事务、令牌和请求号非空。通过后交给 `Receive` 入队。待处理上限为 128，投递的闭包弱引用当前分发上下文。停止后旧队列项不会借用新端点。

| 路由 | 后续动作 |
|---|---|
| Drop | 不入队 |
| Negotiation | 管理器查询历史，进入 `Select` 做准入或仲裁 |
| Request | 找到活动事务，核对令牌、协商角色后交给 Connector |
| Response | 交给活动事务的 `Deliver` |
| Unsupported | 结构化入口可将未知请求交给管理器报告不支持，字节入口会先检查枚举范围 |

### 3.2 用请求号 7 追一份应答

[signalling.cc · L157–188](../../p2p/signalling/signalling.cc#L157-L188)

```cpp
bool PunchSignaling::Deliver(TraversalMessage message) {
  auto pending = pending_.lock();
  if (!pending || pending->ready.triggered()) {
    return false;
  }
  const auto& request = pending->request;
  if (message.kind != MessageKind::Response || message.type != request.type ||
      message.transaction_id != request.transaction_id ||
      message.request_id != request.request_id ||
      message.session_token != request.session_token ||
      message.local_peer != request.remote_peer ||
      message.remote_peer != request.local_peer) {
    return false;
  }
  if (auto error = std::get_if<TraversalError>(&message.payload)) {
    if (error->reason == FailureReason::kNone) {
      return false;
    }
  } else if (!((request.type == Operation::NegotiateTraversal &&
                std::holds_alternative<TraversalNegotiated>(message.payload)) ||
               (request.type == Operation::SelectPunchListener &&
                std::holds_alternative<ListenerSelected>(message.payload)) ||
               ((request.type == Operation::SendPunchPacketCone ||
                 request.type == Operation::SendPunchPacketEasySym ||
                 request.type == Operation::SendPunchPacketBothEasySym) &&
                std::holds_alternative<PunchCompleted>(message.payload)))) {
    return false;
  }
  pending->result = std::move(message.payload);
  pending->ready.trigger();
  return true;
}
```

假设 A 的当前协商请求号为 7。B 的 `Response` 交换两端身份，保留事务、请求号、操作和令牌。若返回的是编号 6 的合法应答，它可能通过接收端分类，仍会被 `Deliver` 拒绝。编号正确时还要检查应答载荷，最后先写 `result` 再触发 `ready`。这一顺序保证被同步唤醒的协程能看到结果。

### 3.3 重发和迟到的发送错误

[signalling.cc · L203–226](../../p2p/signalling/signalling.cc#L203-L226)

```cpp
  // A second concurrent request would orphan the original response waiter.
  if (!pending_.expired()) {
    co_return TraversalError{FailureReason::kBusy};
  }
  auto pending = std::make_shared<Pending>();
  pending->request = identity_;
  pending->request.type = operation;
  pending->request.request_id = ++sequence_;
  pending->request.payload = std::move(payload);
  pending_ = pending;
  while (!pending->ready.triggered() && base::Clock::Get()->Now() < deadline) {
    send_(pending->request);
    // Local adapters can complete or interrupt the request inline. In that
    // case there is no timer to arm and no outstanding wait to cancel.
    if (pending->ready.triggered()) {
      break;
    }
    auto next =
        base::Clock::Get()->Now() + base::TimeDelta::FromMilliseconds(100);
    co_await coro::anyOf(pending->ready.get(),
                         executor.WaitUntil(next < deadline ? next : deadline));
  }
  pending_.reset();
  co_return std::move(pending->result);
```

同一 `PunchSignaling` 只允许一个未完成的出站请求。先登记 `Pending` 再发送，允许适配器同步完成。等待到 100 ms 或更早的总截止时间，重发沿用原请求号。角色切换时 `Interrupt` 结束原等待。

[帧发送失败](../../p2p/signalling/signalling.cc#L42-L72) 使用 `SendId` 构造对应的失败应答。它只处理请求，仍要通过当前等待项的匹配检查。旧请求的延迟错误不能结束新请求。应答发送失败可由对端重发原请求后重放结果。

### 3.4 如何验证边界

[signalling.cc 测试](../../tests/signalling.cc#L21-L81) 用双栈候选检查往返编码、每一个截断前缀、尾随字节、版本、非法标志、身份不匹配及错误载荷。[FrameFailure](../../tests/m3.cc#L1137) 则从实际事务核对发送失败。调试时依次观察 `DecodeSignal → ClassifySignal → Receive → Deliver`，可以定位一份消息在哪一层停止推进。

[上篇 011](011-punch_algorithms_cn.md) · [M3 学习目录](../m3_implementation.md)
