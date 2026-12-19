# 013 PeerConn 如何按 PeerId 管理多条连接

上篇 [012 Agent 调度](012-agent_cn.md) · [源码学习目录](README.md)

> **本篇先看什么**　先按 PeerId 跟踪一条连接从登记到断开，再加入重连和多个对端。比较单条通道关闭与节点整体停止的等待范围。

同一个 PeerId 断开又重连，旧的发送任务会把数据交给新通道吗？从 [双端示例](../../examples/peer_conn/main.cc) 进入 [PeerConn](../../p2p/peer_conn.h)，跟踪一条记录从登记、交付到删除的过程。

## 1. 一个 PeerConn 如何管理多个对端？

![PeerConn 与 Agent 的关系](../figures/architecture_cn.svg)

一个本地节点在所属执行器上创建一个 `PeerConn`。它持有一个 Agent、按 PeerId 查询的 `peers_` 和底层关闭事件集合。连接建立后，应用取得 `ConnectionInfo`，通道留在表内。需要直接接管通道的调用方式见 [012](012-agent_cn.md)。

### 1.1 一条记录如何从 Connecting 走到 Closing？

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

## 2. 主动连接与入站连接共用一张对端表

[peer_conn.cc · L60–113](../../p2p/peer_conn.cc#L60-L113)

```cpp
base::Status PeerConn::Start() {
  // ...
  auto weak = weak_from_this();
  p2p::Callbacks cb;
  // ...
  // 主动连接和获准的入站连接都走这个入口，二者使用相同的对端表。
  cb.on_traversal_started = [weak](PeerId id, TransactionId tx) {
    // Agent 只保存弱引用。回调期间临时取得强引用，
    // 避免 PeerConn 和 Agent 互相保活。
    if (auto self = weak.lock()) {
      // 首次登记时以本地事务号创建 Connecting 记录。
      // 已有记录不会被重复通知覆盖。
      self->peers_.try_emplace(id, tx);
    }
  };
  // 失败通知只带事务号。Failed 据此查找尚未持有通道的记录，再通知应用。
  cb.on_failed = [weak](TransactionId tx, FailureReason reason) {
    if (auto self = weak.lock()) {
      self->Failed(tx, reason);
    }
  };
  // 成功结果拥有唯一通道句柄，必须移动到 Connected 中，
  // 才能由对端表接管。
  cb.on_traversal_succeeded = [weak](TraversalResult result) {
    if (auto self = weak.lock()) {
      self->Connected(std::move(result));
    }
  };
  // 这些适配回调必须在启动前安装。启动失败时 started_ 保持为假。
  agent_->SetCallbacks(std::move(cb));
  auto status = agent_->Start();
  started_ = status.ok();
  return status;
}
```

[Start](../../p2p/peer_conn.cc#L60-L93) 将应用回调适配到底层 Agent。`allow_candidate` 必须存在，入站还要由 `on_incoming` 接受。主动和被动事务都由 `on_traversal_started` 登记。回调捕获弱引用，避免 PeerConn 经 Agent 的回调再次强持有自己。

## 3. on_connected 返回后，为什么要重新查表？

[peer_conn.cc · L139–189](../../p2p/peer_conn.cc#L139-L189)

```cpp
void PeerConn::Connected(TraversalResult result) {
  auto id = result.remote_peer;
  auto& peer = peers_.at(id);
  // ...
  // 在进入应用回调前，先把通道所有权交给对应的表项。
  peer.channel = std::move(result.channel);
  peer.phase = Phase::Connected;
  ConnectionInfo info{id,
                      result.transaction_id,
                      peer.channel->id(),
                      result.local_address,
                      result.remote_address,
                      result.local_nat_type,
                      result.remote_nat_type,
                      result.connection_method,
                      result.punch_duration};
  // 进入这里时已经保存通道并标为 Connected，
  // 应用在回调内就可以发送或断开。
  if (callbacks_.on_connected) {
    callbacks_.on_connected(info);
  }

  // 回调可能同步关闭连接。重新查表，不继续使用回调前保存的表项引用。
  auto* channel = Channel(id);
  // 同一 PeerId 可能已经重连。核对 ChannelId，
  // 防止把旧回调装到新通道上。
  if (!channel || channel->id() != info.channel_id) {
    return;
  }
  auto weak = weak_from_this();
  // 启动接收时可能立即回放早到数据，因此此时连接信息和应用回调必须已就绪。
  auto status = channel->StartReceive(
      [weak, id](base::ReceiveBatch batch) {
        // 仅在节点仍存在且对端仍处于 Connected 时交给业务。
        // batch 的数据只在回调内借用。
        if (auto self = weak.lock();
            self && self->Channel(id) && self->callbacks_.on_receive) {
          self->callbacks_.on_receive(id, batch);
        }
      },
      // 已经启动的接收发生错误时，统一进入关闭流程，等待通道资源排空。
      [weak, id](base::Status) {
        if (auto self = weak.lock()) {
          self->Close(id, DisconnectReason::ReceiveError);
        }
      });
  // 连启动接收都失败时也要关闭，避免表中留下无法接收的已连接记录。
  if (!status.ok()) {
    Close(id, DisconnectReason::ReceiveError);
  }
}
```

[Connected](../../p2p/peer_conn.cc#L139-L163) 先记录底层关闭事件。若此时已停止或对端正在关闭，释放迟到的通道并走失败路径。正常情况下先保存通道并设置 Connected，再通知应用。应用可能在回调里立即断开，所以必须重新查询并比较 ChannelId。`StartReceive` 还可能同步交付确认阶段暂存的数据。

## 4. 断开再重连，旧发送任务会用哪条通道？

[peer_conn.cc · L321–332](../../p2p/peer_conn.cc#L321-L332)

```cpp
coro::Task<base::SendBatchResult> PeerConn::async_send_batch(
    PeerId id,
    std::span<const base::ConstBuffer> buffers) {
  // 这是返回 Task 的普通函数。调用此函数时就查表，
  // 尚未等到调用者 co_await。
  auto* channel = Channel(id);
  if (!channel) {
    // 此刻没有可用通道就生成失败任务。后来即使重连，这次操作也不会自动重试。
    return RejectSend();
  }
  // 复制的是缓冲区描述符。载荷字节仍由调用者保活，直至异步发送完成。
  std::vector<base::ConstBuffer> copy(buffers.begin(), buffers.end());
  // Packets 用当前通道的本地和远端地址构造数据报，
  // 描述符引用 copy 中的元素。
  auto packets = Packets(*channel, copy);
  // 先向当前通道取得发送任务。稍后执行任务时无需再次按 PeerId 查找通道。
  auto task = channel->async_send_batch(packets);
  // 两个向量一起移入 SendPackets 的协程帧，
  // 让数据报和缓冲区描述符跨挂起点存活。
  return SendPackets(std::move(task), std::move(packets), std::move(copy));
}
```

假设创建发送任务时 Peer B 使用通道 C1，随后 B 断开并用 C2 重连，最后才等待旧任务。创建任务时已经查询 C1 并取得该通道的异步操作。`SendPackets` 只等待原操作，没有再次按 PeerId 查询。描述符复制进协程帧，应用仍需保证它们指向的有效载荷在发送结束前可用。

同步提交的 `Send` 包装 `SendBatch`，每个缓冲区对应一个数据报。[Packets](../../p2p/peer_conn.cc#L14-L25) 从通道补出目的地址和本地源 IP。发送被受理和异步发送完成分两个时刻观察。

## 5. 从断开一个对端到停止整个节点

[peer_conn.cc · L204–238](../../p2p/peer_conn.cc#L204-L238)

```cpp
std::shared_ptr<coro::Event> PeerConn::Close(PeerId id,
                                             DisconnectReason reason) {
  auto it = peers_.find(id);
  // 对端已经移除时没有需要等待的工作。外层 Wait 会直接完成。
  if (it == peers_.end()) {
    return {};
  }
  auto& peer = it->second;
  // 先复制完成事件。后面的 Cancel 可能同步触发 Failed 并删除这条记录。
  auto done = peer.done;
  // 第二个关闭请求复用原等待事件，不重复触发取消或通道关闭。
  if (peer.phase == Phase::Closing) {
    return done;
  }
  // 先标记 Closing，后续 Channel 查询立即失败，
  // 避免关闭期间继续提交新发送。
  peer.phase = Phase::Closing;
  if (peer.channel) {
    // 已交付通道先停收，再异步等待关闭。
    // DrainChannel 持有 self 到回调和通知结束。
    peer.channel->StopReceive();
    executor_.Spawn(&DrainChannel, shared_from_this(), id, reason);
  } else {
    // 还在建连，只有事务可以取消。调用后不再访问 peer 引用。
    agent_->Cancel(peer.transaction);
  }
  return done;
}

coro::Task<void> PeerConn::Drain(std::shared_ptr<PeerConn> self) {
  // 先让 Agent 排空建连任务、退役监听器，
  // 已交付通道仍在 peers_ 中。
  co_await self->agent_->async_stop();
  // 一次只取一个 PeerId。挂起期间回调可能改动表，恢复后需要重新查找。
  while (!self->peers_.empty()) {
    auto done =
        self->Close(self->peers_.begin()->first, DisconnectReason::Stopped);
    // 等待该记录完成移除和通知。这里只等通道，不等它与其他对端共用的端口。
    co_await *done;
  }
  // 全部通道释放后再等底层关闭，避免第一个共享端口挡住后续通道的关闭。
  for (auto& event : self->socket_events_) {
    co_await *event;
  }
  self->socket_events_.clear();
  // 所有并发调用 async_stop 的等待者都通过同一个事件恢复。
  self->stopped_.trigger();
}
```

`async_disconnect` 调用时就进入 `Close`，返回的任务负责等待。连接中会取消事务，已有通道则先停止接收再异步关闭，重复关闭共享 `done`。`Failed` 和 `DrainChannel` 都先移除表项，再通知应用，最后触发原记录的完成事件。

`async_stop` 返回持有自身的任务。等待时首次进入 `Stop` 启动 Drain，后续等待者共享 `stopped_`。先停 Agent、逐个关闭剩余对端，再等全部底层端口关闭。即使任务已经完成，保留任务对象仍可能延长 PeerConn 的寿命。

## 6. 用测试核对重连和对象释放的顺序

在 [tests/peer_conn.cc](../../tests/peer_conn.cc#L108-L197) 中依次定位暂缓首个应答、重连后启动旧发送任务和释放停止任务三个场景。断点放在 `Channel`、`DrainChannel`、`Stop`，分别观察通道 ID、表项擦除和最后一个强引用的释放。

---

**读完自测**　旧发送任务在重连后才启动，会使用哪条通道？

上篇 [012 Agent 调度](012-agent_cn.md) · [源码学习目录](README.md)
