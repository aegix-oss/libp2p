# 010 PeerConn 如何按 PeerId 管理多条连接

[上篇 009](009-agent_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 011](011-punch_algorithms_cn.md)

同一个 PeerId 断开又重连，旧的发送任务会把数据交给新通道吗？从 [双端示例](../../examples/peer_conn/main.cc) 进入 [PeerConn](../../p2p/peer_conn.h)，跟踪一条记录从登记、交付到删除的过程。

## 1. 模块框架

![PeerConn 与 Agent 的关系](../figures/architecture_cn.svg)

一个本地节点在所属执行器上创建一个 `PeerConn`。它持有一个 Agent、按 PeerId 查询的 `peers_` 和底层关闭事件集合。连接建立后，应用取得 `ConnectionInfo`，通道留在表内。需要直接接管通道的调用方式见 [009](009-agent_cn.md)。

## 2. 状态和回调顺序

```mermaid
stateDiagram-v2
  [*] --> Connecting: on_traversal_started
  Connecting --> Connected: 保存通道
  Connecting --> Closing: 取消连接
  Connecting --> [*]: Failed
  Connected --> Closing: 本地断开、接收错误或停止
  Closing --> [*]: Failed 或 DrainChannel
```

`Connect` 返回 `Status`。同一 PeerId 的记录在 Connecting、Connected、Closing 任一状态下都会阻止重复发起。`Channel` 要求处于 Connected 且整个节点没有停止，`IsConnected` 和发送都经过这个判断。`ConnectionCount` 仅计入已连接记录，停止中直接返回 0。

## 3. 从调用方进入源码

### 3.1 两端怎样登记同一类记录

[peer_conn.cc · L94–113](../../p2p/peer_conn.cc#L94-L113)

```cpp
  cb.on_traversal_started = [weak](PeerId id, TransactionId tx) {
    if (auto self = weak.lock()) {
      self->peers_.try_emplace(id, tx);
    }
  };
  cb.on_failed = [weak](TransactionId tx, FailureReason reason) {
    if (auto self = weak.lock()) {
      self->Failed(tx, reason);
    }
  };
  cb.on_traversal_succeeded = [weak](TraversalResult result) {
    if (auto self = weak.lock()) {
      self->Connected(std::move(result));
    }
  };
  agent_->SetCallbacks(std::move(cb));
  auto status = agent_->Start();
  started_ = status.ok();
  return status;
}
```

[Start](../../p2p/peer_conn.cc#L60-L93) 将应用回调适配到底层 Agent。`allow_candidate` 必须存在，入站还要由 `on_incoming` 接受。主动和被动事务都由 `on_traversal_started` 登记。回调捕获弱引用，避免 PeerConn 经 Agent 的回调再次强持有自己。

### 3.2 为什么 on_connected 返回后再查一次表

[peer_conn.cc · L164–189](../../p2p/peer_conn.cc#L164-L189)

```cpp
  if (callbacks_.on_connected) {
    callbacks_.on_connected(info);
  }

  // User code can disconnect inline. StartReceive can replay data inline too.
  auto* channel = Channel(id);
  if (!channel || channel->id() != info.channel_id) {
    return;
  }
  auto weak = weak_from_this();
  auto status = channel->StartReceive(
      [weak, id](base::ReceiveBatch batch) {
        if (auto self = weak.lock();
            self && self->Channel(id) && self->callbacks_.on_receive) {
          self->callbacks_.on_receive(id, batch);
        }
      },
      [weak, id](base::Status) {
        if (auto self = weak.lock()) {
          self->Close(id, DisconnectReason::ReceiveError);
        }
      });
  if (!status.ok()) {
    Close(id, DisconnectReason::ReceiveError);
  }
}
```

[Connected](../../p2p/peer_conn.cc#L139-L163) 先记录底层关闭事件。若此时已停止或对端正在关闭，释放迟到的通道并走失败路径。正常情况下先保存通道并设置 Connected，再通知应用。应用可能在回调里立即断开，所以必须重新查询并比较 ChannelId。`StartReceive` 还可能同步交付确认阶段暂存的数据。

### 3.3 旧发送任务能否跨越重连

[peer_conn.cc · L321–332](../../p2p/peer_conn.cc#L321-L332)

```cpp
coro::Task<base::SendBatchResult> PeerConn::async_send_batch(
    PeerId id,
    std::span<const base::ConstBuffer> buffers) {
  auto* channel = Channel(id);
  if (!channel) {
    return RejectSend();
  }
  std::vector<base::ConstBuffer> copy(buffers.begin(), buffers.end());
  auto packets = Packets(*channel, copy);
  auto task = channel->async_send_batch(packets);
  return SendPackets(std::move(task), std::move(packets), std::move(copy));
}
```

假设创建发送任务时 Peer B 使用通道 C1，随后 B 断开并用 C2 重连，最后才等待旧任务。创建任务时已经查询 C1 并取得该通道的异步操作。`SendPackets` 只等待原操作，没有再次按 PeerId 查询。描述符复制进协程帧，应用仍需保证它们指向的有效载荷在发送结束前可用。

同步提交的 `Send` 包装 `SendBatch`，每个缓冲区对应一个数据报。[Packets](../../p2p/peer_conn.cc#L14-L25) 从通道补出目的地址和本地源 IP。发送被受理和异步发送完成分两个时刻观察。

### 3.4 断开一端与停止整个节点

[peer_conn.cc · L204–238](../../p2p/peer_conn.cc#L204-L238)

```cpp
std::shared_ptr<coro::Event> PeerConn::Close(PeerId id,
                                             DisconnectReason reason) {
  auto it = peers_.find(id);
  if (it == peers_.end()) {
    return {};
  }
  auto& peer = it->second;
  auto done = peer.done;
  if (peer.phase == Phase::Closing) {
    return done;
  }
  peer.phase = Phase::Closing;
  if (peer.channel) {
    peer.channel->StopReceive();
    executor_.Spawn(&DrainChannel, shared_from_this(), id, reason);
  } else {
    // Cancellation may complete synchronously and erase the record.
    agent_->Cancel(peer.transaction);
  }
  return done;
}

coro::Task<void> PeerConn::Drain(std::shared_ptr<PeerConn> self) {
  co_await self->agent_->async_stop();
  while (!self->peers_.empty()) {
    auto done =
        self->Close(self->peers_.begin()->first, DisconnectReason::Stopped);
    co_await *done;
  }
  for (auto& event : self->socket_events_) {
    co_await *event;
  }
  self->socket_events_.clear();
  self->stopped_.trigger();
}
```

`async_disconnect` 调用时就进入 `Close`，返回的任务负责等待。连接中会取消事务，已有通道则先停止接收再异步关闭，重复关闭共享 `done`。`Failed` 和 `DrainChannel` 都先移除表项，再通知应用，最后触发原记录的完成事件。

`async_stop` 返回持有自身的任务。等待时首次进入 `Stop` 启动 Drain，后续等待者共享 `stopped_`。先停 Agent、逐个关闭剩余对端，再等全部底层端口关闭。即使任务已经完成，保留任务对象仍可能延长 PeerConn 的寿命。

### 3.5 用测试核对

在 [tests/peer_conn.cc](../../tests/peer_conn.cc#L108-L197) 中依次定位暂缓首个应答、重连后启动旧发送任务和释放停止任务三个场景。断点放在 `Channel`、`DrainChannel`、`Stop`，分别观察通道 ID、表项擦除和最后一个强引用的释放。

[上篇 009](009-agent_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 011](011-punch_algorithms_cn.md)
