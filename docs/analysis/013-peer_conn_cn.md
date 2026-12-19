# 013 PeerConn 如何管理与一个参与者的连接

上篇 [012 Agent](012-agent_cn.md) · [源码学习目录](README.md)

## 1. A 同时和 B、C 通信，需要几个 PeerConn？

在 A 这一端，应用创建两个实例。第一个绑定 B，第二个绑定 C。每个实例持有自己的 Agent 和信令入口，建连成功后各自持有一条通道。谁在房间里、用户退出时删除哪个实例、断线后何时重试，都由应用决定。

![单个 PeerConn 的组成](../figures/architecture_cn.svg)

先从[双端示例](../../examples/peer_conn/main.cc)看 A 和 B。下面只摘出两端创建对象的部分。注意这里的 `alice` 和 `bob` 分别出现了两次。

```cpp
coro::Task<void> Run(base::Executor& executor, int& result) {
  // ... 准备回环地址、双方身份和配置。
  // A 的本地身份来自 config，最后一个参数指定它要联系谁。
  config.local_peer_id = alice;
  auto a = PeerConn::Create(config, executor, bob);
  // B 在另一端创建方向相反的连接。
  config.local_peer_id = bob;
  auto b = PeerConn::Create(config, executor, alice);
  // ... 配置各自的信令和回调，启动后由 A 发起连接。
}
```

如果 A 还要联系 C，应用沿用 A 的本地身份，另建一个绑定 C 的实例。A 到 B 的实例在重连时也只能联系 B。[Create](../../p2p/peer_conn.cc#L40-L51) 会拒绝空远端身份和本地身份，调用者需要检查返回的指针。

每个实例的监听缓存和统计独立。如果多个实例需要复用 NAT 检测结果，应用可以在创建时传入同一个已启动的外部 `NatCollector`，并在所有使用者停止后再停止它。

## 2. 为什么 Connect 不再传 PeerId？

A 创建实例时就把 B 的身份保存在 `remote_` 中。启动前调用 `SetCallbacks` 并设置认证信令发送器。应用收到 B 发来的信令后，按认证来源交给 A 到 B 的实例。如果误投给 A 到 C 的实例，[ReceiveFrame 和 Receive](../../p2p/signalling/signalling.cc#L74-L100) 会在分发之前拒绝不匹配的来源。

[PeerConn::Connect](../../p2p/peer_conn.cc#L254-L260)

```cpp
base::Status PeerConn::Connect(const ConnectOptions& options) {
  // 尚未启动、已经停机或上一次连接仍在处理时，同步拒绝。
  if (!started_ || stopping_ || phase_ != Phase::Idle) {
    return base::FailedPreconditionError(
        "not running or connection already active");
  }
  // 由实例补上创建时绑定的远端身份。成功只代表受理。
  return agent_->Connect(remote_, options).status();
}
```

B 没有主动调用 `Connect()`，它如何知道建连开始了？[Start](../../p2p/peer_conn.cc#L63-L118) 给 Agent 安装了回调。B 先核对身份和候选授权，再由 `on_incoming` 决定是否接受。未设置入站许可时默认拒绝。只要任务获准，主动方和被动方都会收到同一种事务通知。

```cpp
base::Status PeerConn::Start() {
  // ... 检查生命周期，安装授权和 NAT 回调。
  cb.on_traversal_started = [weak](PeerId id, TransactionId tx) {
    // 确认对象仍在，且事务属于本实例绑定的参与者。
    if (auto self = weak.lock(); self && id == self->remote_) {
      // 双方同时发起时，取消操作仍然使用这个本地事务号。
      self->transaction_ = tx;
      // 每次重连创建新事件，避免上一次断开的等待者等到下一次。
      self->done_ = std::make_shared<coro::Event>();
      self->phase_ = Phase::Connecting;
    }
  };
  // ... 安装成功与失败回调并启动 Agent。
}
```

## 3. A 在 on_connected 里面能立即发包吗？

可以。[Connected](../../p2p/peer_conn.cc#L136-L189) 先核对远端身份和本地事务号。若应用已请求取消或停机，就释放刚收到的通道并报告失败。正常情况下按以下顺序交付。

```cpp
void PeerConn::Connected(TraversalResult result) {
  // ... 保存 Socket 关闭事件并核对本次结果。
  // 把通道移到当前实例。此后 IsConnected() 才返回 true。
  channel_ = std::move(result.channel);
  phase_ = Phase::Connected;
  // ... 用实际地址、通道编号等构造 ConnectionInfo。
  if (callbacks_.on_connected) {
    callbacks_.on_connected(info);
  }
  // 应用可能在回调里直接请求断开，所以回来后必须重新检查。
  auto* channel = Channel();
  if (!channel || channel->id() != info.channel_id) {
    return;
  }
  // ... 调用 StartReceive，交付握手期间缓存的早到业务包。
}
```

这里的顺序让应用有机会先初始化接收状态。否则 `StartReceive` 一旦同步交付缓存数据，应用就可能在得知连接成功前先收到业务包。直接接管通道的另一种用法见 [012 Agent](012-agent_cn.md)。

## 4. A 断开又重连，旧发送任务会发到新通道吗？

假设 A 通过通道 C1 创建一个发送任务，暂时不等待它。接着 A 断开与 B 的连接，重连得到 C2。最后才执行旧任务。虽然远端都是 B，旧任务仍绑定 C1。

[PeerConn::async_send_batch](../../p2p/peer_conn.cc#L300-L310)

```cpp
coro::Task<base::SendBatchResult> PeerConn::async_send_batch(
    std::span<const base::ConstBuffer> buffers) {
  // 在调用时就确定通道。这个函数自身没有 co_await。
  auto* channel = Channel();
  if (!channel) {
    return RejectSend();
  }
  // 复制缓冲区描述符。应用仍需保留实际载荷直到任务完成。
  std::vector<base::ConstBuffer> copy(buffers.begin(), buffers.end());
  auto packets = Packets(*channel, copy);
  // 先向 C1 取得操作，再把操作和描述符一起交给协程。
  auto task = channel->async_send_batch(packets);
  return SendPackets(std::move(task), std::move(packets), std::move(copy));
}
```

[SendPackets](../../p2p/peer_conn.cc#L285-L293) 只等待已经创建的操作。C1 关闭后再启动旧任务会收到失败结果，C2 不会接手这批数据。

## 5. 退出房间和临时断线有什么区别？

如果只是临时断开与 B 的连接，等待 `async_disconnect()` 即可。A 到 C 的实例继续运行。下次联系 B，仍可在原实例上调用 `Connect()`。

[PeerConn::Close](../../p2p/peer_conn.cc#L203-L216)

```cpp
std::shared_ptr<coro::Event> PeerConn::Close(DisconnectReason reason) {
  // Idle 没有待处理的任务。Closing 复用当前这次断开的完成事件。
  if (phase_ == Phase::Idle || phase_ == Phase::Closing) {
    return done_;
  }
  auto done = done_;
  phase_ = Phase::Closing;
  if (channel_) {
    // 已连通，先停收，再等已受理的发送及回调结束。
    channel_->StopReceive();
    executor_.Spawn(&DrainChannel, shared_from_this(), reason);
  } else {
    // 仍在建连，取消本地事务，最终报告 on_connect_failed。
    agent_->Cancel(transaction_);
  }
  return done;
}
```

已连接的实例由 [DrainChannel](../../p2p/peer_conn.cc#L191-L201) 释放通道，回到 Idle 并通知 `on_disconnected`。本地 UDP 关闭不会自动通知远端。

如果确定不再使用这个实例，应用应在所属执行器上等待 `async_stop()`。它是终态，同一个对象不能再次启动。

[PeerConn::Drain](../../p2p/peer_conn.cc#L218-L228)

```cpp
coro::Task<void> PeerConn::Drain(std::shared_ptr<PeerConn> self) {
  // 先停本实例的 Agent，结束未完成的建连和内部监听。
  co_await self->agent_->async_stop();
  // 已交付的通道由 PeerConn 持有，仍要单独等待它排空。
  if (auto done = self->Close(DisconnectReason::Stopped)) {
    co_await *done;
  }
  // 历次重连可能留下尚未完成的底层关闭事件。
  for (auto& event : self->socket_events_) {
    co_await *event;
  }
  self->socket_events_.clear();
  self->stopped_.trigger();
}
```

[测试](../../tests/peer_conn.cc)中可以跟踪三个现象：投错实例的信令被拒绝，旧任务无法跨重连发送，停止到 A 的实例后到 B 的实例仍连通。测试中的参与者数组由调用者维护。

同一参与者未来如何使用多条通道，见 [ChannelManager 设计提案](../channel_manager_design.md)。当前代码只持有一条通道。

上篇 [012 Agent](012-agent_cn.md) · [源码学习目录](README.md)
