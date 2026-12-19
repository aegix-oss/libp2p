# 006 Signalling 字节编解码与消息路由

上篇 [005 双向验证](005-punch_validator_cn.md) · [源码学习目录](README.md) · 下篇 [007 角色协商](007-traversal_signaling_cn.md)

> **本篇先看什么**　先跟请求号 7 的一问一答，按编码、接收、分发和唤醒的顺序读。把操作类型当成标签，下一篇再分析协商内容。

`ReceiveFrame` 返回 true 之后，为什么发起方还可能超时？从一条协商应答经过的三个检查点看，帧格式、身份路由和等待中的请求分别由谁判断。

## 1. 发送信令的两种入口：结构化消息与字节帧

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

## 2. 一帧信令按什么顺序读写字段？

[消息定义](../../p2p/signalling/messages.h) 描述双方交换的结构。字节接口有独立的变长编码，和 [005 的 66 字节 UDP 报文](005-punch_validator_cn.md) 走不同入口。

[codec.cc · L12–239](../../p2p/signalling/codec.cc#L12-L239)

```cpp
template <bool Reading>
struct Codec {
  // ...
  bool Message(TraversalMessage& m) {
    // 编码时写入固定标识和版本。解码时 Number 会先读入实际值，
    // 再与常量比较。
    uint32_t magic = 0x50325001;
    // 条件按顺序短路。任何字段被截断或取值越界，都不会继续解析后面的载荷。
    return Number(magic) && magic == 0x50325001 &&
           // 先区分操作和请求方向，Body 稍后据此确定允许出现的载荷类型。
           Enum(m.type, Operation::SendPunchPacketBothEasySym) &&
           Enum(m.kind, MessageKind::Response) && Id(m.transaction_id) &&
           // 请求号区分同一事务内的多次操作，令牌随应答原样返回。
           Number(m.request_id) && Id(m.session_token) && Id(m.local_peer) &&
           // 两端身份必须非空且不同。发端是否与认证通路一致，
           // 还要由 ClassifySignal 检查。
           Id(m.remote_peer) && !m.local_peer.empty() &&
           !m.remote_peer.empty() && m.local_peer != m.remote_peer &&
           !m.transaction_id.empty() && m.request_id &&
           // 完成信封检查才解析正文。DecodeSignal 还会检查帧末是否存在多余字节。
           !m.session_token.empty() && Body(m);
  }
};
```

按顺序写入标识 `50 32 50 01`、操作、方向、事务 ID、请求号、令牌、发端 ID、收端 ID 和载荷。`Number` 按大端序处理无符号整数，`Enum` 检查枚举范围。`Body` 按操作和方向选择载荷。候选列表最多两项，帧上限 1024 字节。解码必须消耗整帧，应用使用流式传输时需要先切分消息边界。

## 3. ReceiveFrame 返回 true 后，消息去了哪里？

[signalling.cc · L74–104](../../p2p/signalling/signalling.cc#L74-L104)

```cpp
bool Signalling::ReceiveFrame(PeerId peer, std::span<const std::byte> frame) {
  // 先检查分发端点和待处理数量。队列已满时直接拒绝，避免继续做解码工作。
  if (!dispatch_context_ || !dispatch_context_->dispatch ||
      dispatch_context_->pending_messages >= 128) {
    return false;
  }
  // 仅字节入口需要解码。peer 必须来自应用已经认证的连接。
  auto message = DecodeSignal(frame);
  if (!message || ClassifySignal(local_, peer, *message) == SignalRoute::Drop) {
    return false;
  }
  // true 表示通过帧和路由检查并提交分发，
  // 当前事务是否接受还要稍后才能知道。
  Receive(peer, std::move(*message));
  return true;
}

void Signalling::Receive(PeerId peer, TraversalMessage message) {
  // 结构化入口也可被应用直接调用，
  // 不能假设它已经通过 ReceiveFrame 的检查。
  if (!dispatch_context_ || !dispatch_context_->dispatch ||
      dispatch_context_->pending_messages >= 128) {
    return;
  }
  // 核对认证身份、收件人和请求方向。Drop 消息不会消耗队列名额。
  auto route = ClassifySignal(local_, peer, message);
  if (route == SignalRoute::Drop) {
    return;
  }
  // 投递前先占一个名额。按值移动消息，执行器稍后处理时不再依赖传入的帧缓冲区。
  ++dispatch_context_->pending_messages;
  executor_.Post([weak = std::weak_ptr<DispatchContext>(dispatch_context_),
                  route, peer, message = std::move(message)]() mutable {
    // Stop 会释放原分发上下文。弱引用失效时丢弃旧消息，
    // 不转交给后来启动的端点。
    if (auto context = weak.lock()) {
      // 开始执行就释放排队名额，然后才调用管理器，允许回调继续投递后续消息。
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

## 4. 跟踪请求号 7，找出唤醒等待协程的条件

[signalling.cc · L157–188](../../p2p/signalling/signalling.cc#L157-L188)

```cpp
bool PunchSignaling::Deliver(TraversalMessage message) {
  // 等待项由请求协程持有。协程已退出或首份应答已触发事件时，忽略迟到副本。
  auto pending = pending_.lock();
  if (!pending || pending->ready.triggered()) {
    return false;
  }
  const auto& request = pending->request;
  // 先核对方向、操作、事务、请求号和令牌，避免同一事务的旧应答唤醒新请求。
  if (message.kind != MessageKind::Response || message.type != request.type ||
      message.transaction_id != request.transaction_id ||
      message.request_id != request.request_id ||
      message.session_token != request.session_token ||
      // 应答的发件人是请求的收件人，两个 PeerId 要交叉比较。
      message.local_peer != request.remote_peer ||
      message.remote_peer != request.local_peer) {
    return false;
  }
  // 错误载荷也能结束等待，但 kNone 不是有效的失败原因。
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
                 // 进入这里说明应答类型与请求不符。
                 // 例如监听选择只能接收 ListenerSelected。
                 // 不能用一份 PunchCompleted 唤醒正在等待监听地址的请求。
                 request.type == Operation::SendPunchPacketBothEasySym) &&
                std::holds_alternative<PunchCompleted>(message.payload)))) {
    return false;
  }
  // 先移动结果，再触发事件。等待者可能在 trigger 内恢复并立即取走结果。
  pending->result = std::move(message.payload);
  pending->ready.trigger();
  return true;
}
```

假设 A 的当前协商请求号为 7。B 的 `Response` 交换两端身份，保留事务、请求号、操作和令牌。若返回的是编号 6 的合法应答，它可能通过接收端分类，仍会被 `Deliver` 拒绝。编号正确时还要检查应答载荷，最后先写 `result` 再触发 `ready`。这一顺序保证被同步唤醒的协程能看到结果。

## 5. 请求重发后，迟到的发送错误会影响谁？

[signalling.cc · L198–227](../../p2p/signalling/signalling.cc#L198-L227)

```cpp
coro::Task<TraversalPayload> PunchSignaling::async_request(
    base::Executor& executor,
    Operation operation,
    TraversalPayload payload,
    base::Timestamp deadline) {
  // 每笔事务同时只允许一个出站等待项。覆盖旧项会使第一份应答找不到接收者。
  if (!pending_.expired()) {
    co_return TraversalError{FailureReason::kBusy};
  }
  // 协程帧持有强引用，Deliver 只通过弱引用短暂访问。
  // 取消后旧应答会自然失去目标。
  auto pending = std::make_shared<Pending>();
  pending->request = identity_;
  pending->request.type = operation;
  // 只在创建新请求时递增编号。后面循环重发的始终是同一编号和载荷。
  pending->request.request_id = ++sequence_;
  pending->request.payload = std::move(payload);
  // 先登记再发送，即使本地适配器同步回送应答，也能找到这笔等待。
  pending_ = pending;
  // 每次重传前检查原始截止时间，丢包不会延长事务总期限。
  while (!pending->ready.triggered() && base::Clock::Get()->Now() < deadline) {
    send_(pending->request);
    // 发送期间可能已经收到回复，或因双发起切换角色而被 Interrupt 唤醒。
    if (pending->ready.triggered()) {
      break;
    }
    // 下次唤醒取 100 ms 后与总期限中的较早者。应答先到则取消计时等待。
    auto next =
        base::Clock::Get()->Now() + base::TimeDelta::FromMilliseconds(100);
    co_await coro::anyOf(pending->ready.get(),
                         executor.WaitUntil(next < deadline ? next : deadline));
  }
  // 先撤销登记再交还结果，下一次请求可以立即开始，旧回复不会被重复消费。
  pending_.reset();
  co_return std::move(pending->result);
}
```

同一 `PunchSignaling` 只允许一个未完成的出站请求。先登记 `Pending` 再发送，允许适配器同步完成。等待到 100 ms 或更早的总截止时间，重发沿用原请求号。角色切换时 `Interrupt` 结束原等待。

[帧发送失败](../../p2p/signalling/signalling.cc#L42-L72) 使用 `SendId` 构造对应的失败应答。它只处理请求，仍要通过当前等待项的匹配检查。旧请求的延迟错误不能结束新请求。应答发送失败可由对端重发原请求后重放结果。

## 6. 用截断帧、错误身份和发送失败验证边界

[signalling.cc 测试](../../tests/signalling.cc#L21-L81) 用双栈候选检查往返编码、每一个截断前缀、尾随字节、版本、非法标志、身份不匹配及错误载荷。[FrameFailure](../../tests/m3.cc#L1137) 则从实际事务核对发送失败。调试时依次观察 `DecodeSignal → ClassifySignal → Receive → Deliver`，可以定位一份消息在哪一层停止推进。

---

**读完自测**　帧已经入队，为什么等待应答的协程还可能没有恢复？

上篇 [005 双向验证](005-punch_validator_cn.md) · [源码学习目录](README.md) · 下篇 [007 角色协商](007-traversal_signaling_cn.md)
