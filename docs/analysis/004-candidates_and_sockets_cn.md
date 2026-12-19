# 004 候选配对与 Socket 管理

上篇 [003 NAT 检测](003-nat_detection_cn.md) · [源码学习目录](README.md) · 下篇 [005 双向验证](005-punch_validator_cn.md)

> **本篇先看什么**　先看 A 提出一个地址、B 回答一个地址，两端怎样用同一个编号记住这对地址。再看每一端如何找到实际发包的 Socket。

**候选编号 `pair_id` 是本次连接中，双方用来指认同一对待验证地址的编号。** 下文把它叫作“候选对编号”。之所以叫“候选”，是因为双方还没有用 UDP 证明这对地址能互通。

## 1. 从一个候选地址到一对候选地址

### 1.1 A 还不知道 B 的地址，为什么就能先编号？

先假设 A 和 B 各有一个 IPv4 地址。A 打开一个 UDP Socket，得到 `192.168.1.10:51000`。A 想让 B 试着往这里发包，于是把这个地址作为一个**候选**告诉 B。

看两端实际交换的信息。下面只保留直连协商中与配对有关的字段。

```text
A → B  请求    pair_id = 1    Host    192.168.1.10:51000
B → A  应答    pair_id = 1    Host    192.168.1.20:52000
```

1. **A 提议时**，A 先给这次尝试分配编号 1。A 只填了自己这一端，B 的地址还空着。
2. **B 应答时**，B 选出自己的 IPv4 地址，在应答里也写 1，表示“用我这个地址，和你刚才提的 1 号地址配成一对”。
3. **A 收到应答后**，A 按 1 找到原来的记录，填入 B 的地址。现在双方各有一份完整记录，本地和远端的方向刚好相反。

| 谁在看自己的记录 | 候选对编号 | 从哪里发（local） | 往哪里发（remote） |
|---|---|---|---|
| A | 1 | 192.168.1.10:51000 | 192.168.1.20:52000 |
| B | 1 | 192.168.1.20:52000 | 192.168.1.10:51000 |

这就解释了为什么编号写在 [Candidate](../../p2p/core/candidate.h#L13-L18) 里。发信令时，每端只通告自己这一侧的候选，编号把请求和应答中的两个地址联系起来。配好以后，两端分别用 [CandidatePair](../../p2p/agent/traversal_task.h#L14-L21) 保存本地候选、远端候选、本地 Socket 编号和这条路径的验证状态。

### 1.2 有了 IP 和端口，为什么还要编号？

假设 A 又提出一条 IPv6 路径，编号为 3。B 只支持 IPv6，只回了一个地址。A 不能因为它排在应答的第一项，就把它填进请求的第一项。看见应答里的 3，A 就知道该补全哪条记录。

后续 UDP 握手包也带着这个编号。比如 B 收到编号 3 的 Probe，就查第 3 号候选对的验证状态。**编号 3 不表示第三个 Socket，也不固定表示 IPv6。** 如果 A 只打开一个 IPv6 Socket，它的第一个直连候选就会拿到 1。下一笔连接也可以重新使用 1。

### 1.3 选定一对地址后，谁负责找到本地 Socket？

![端口来源与持有者](figures/004-socket_pool-architecture.svg)

[TraversalTask](../../p2p/agent/traversal_task.h) 为一笔事务持有一个池。[Context](../../p2p/core/context.h) 将打开或借用 Socket 与注册收包回调配对。跨事务共享的是 [PunchListenerPool](../../p2p/punch/punch_listener.cc) 里的监听器。

### 1.4 对照候选对编号、本地 Socket 编号和数组下标

![双栈直连加一轮普通打洞的示例](figures/004-socket_pool.svg)

图中用两个直连端口和一个映射端口举例。对称打洞可以继续追加候选。`kMaxPairs = 2 + rounds::kCount`，当前为两个 Host 和四个打洞轮次预留空间。`reserve` 避免追加时移动已被回复协程引用的候选。

| 标识 | 谁分配 | 如何使用 |
|---|---|---|
| `SocketId` | 本地池按成功登记顺序从 1 开始 | `Find` 取出本机 IO，0 表示无效 |
| `pair_id` | 直连由事务发起方分配，映射由打洞主动方分配 | 两端交换，直连用 1、3，映射用[分轮偶数](009-punch_algorithms_cn.md) |
| `selected_pair_index` | 本端 `Prepare` | 索引本地候选数组，顺序可因提示而改变 |

还要区分两个地址。`io->local()` 是实际绑定的本地地址，`Candidate::address` 可以是 STUN 观测的映射或预测值。交付时本地端点取前者，远端取已验证的 `pair.check.peer()`。

## 2. 从打开端口到登记收包回调

[![端口从登记到释放](figures/004-flow.svg)](figures/004-flow.svg)

[查看大图](figures/004-flow.svg)

### 2.1 Open 新建端口，Attach 借用已有端口

[context.cc · L6–20](../../p2p/core/context.cc#L6-L20)

```cpp
base::StatusOr<SocketId> Context::OpenSocket(base::IpAddress ip) {
  // 把执行器、Socket 选项和共享预算一并交给池，端口由系统分配。
  auto id = pool.Open(executor, ip, options, budget);
  if (id.ok()) {
    // 只有登记成功才订阅。回调以后用这个本地编号定位实际收包端口。
    subscribe(*id);
  }
  return id;
}

SocketId Context::AttachSocket(SharedUdpSocket::Ptr socket) {
  // 监听池已完成绑定，这里只把现有 IO 的一份强引用交给事务池。
  auto id = pool.Attach(std::move(socket));
  if (id) {
    // 即使复用同一个监听器，每笔事务也需要自己的握手订阅。
    subscribe(id);
  }
  return id;
}
```

### 2.2 绑定失败会占用一个 SocketId 吗？

[socket_pool.cc · L17–53](../../p2p/socket_pool/socket_pool.cc#L17-L53)

```cpp
base::StatusOr<SocketId> SocketPool::Open(
    base::Executor& e,
    base::IpAddress ip,
    base::SocketOptions options,
    std::shared_ptr<PendingBudget> budget) {
  // async_stop 会清空事务 ID。停止后或达到容量上限时，
  // 不再申请端口。
  if (transaction_.empty() || sockets_.size() >= capacity_) {
    return base::FailedPreconditionError("pool closed or full");
  }
  // 用本地 IP 决定地址族，端口 0 表示交给系统挑选空闲端口。
  options.address_family = ip.family();
  auto io = SharedUdpSocket::Open(e, {ip, 0}, options, std::move(budget));
  if (!io.ok()) {
    BASE_LOG_EVERY_N_SEC(Warning, 5, "Candidate bind failed: tx={} error={}",
                         transaction_.ToString(), io.status().ToString());
    // 绑定失败时还没有写入 sockets_，下一次成功仍可使用这个编号。
    return io.status();
  }
  // false 表示由本池创建。先追加再取长度，
  // 因此首个有效 SocketId 是 1。
  sockets_.push_back({std::move(*io), false});
  LOGI("Candidate socket opened: tx={} socket={} family={}",
       transaction_.ToString(), sockets_.size(), ip.IsIPv4() ? "IPv4" : "IPv6");
  return SocketId{sockets_.size()};
}

SocketId SocketPool::Attach(SharedUdpSocket::Ptr io) {
  // 同一底层 IO 在本池中只登记一次，避免同一端口有两个本地编号。
  if (!io || transaction_.empty() || sockets_.size() >= capacity_ ||
      std::any_of(sockets_.begin(), sockets_.end(),
                  [&](const Entry& entry) { return entry.io == io; })) {
    return {};
  }
  // true 表示借用。关闭时还要看监听池或其他事务是否仍持有这个 IO。
  sockets_.push_back({std::move(io), true});
  return SocketId{sockets_.size()};
}

SharedUdpSocket::Ptr SocketPool::Find(SocketId id) const {
  // 先排除 0 和越界编号，防止后面做无符号减法时下溢。
  if (!id || id.value > sockets_.size()) {
    return {};
  }
  // 对外编号从 1 开始，数组下标从 0 开始。按值返回强引用，供调用方保活。
  return sockets_[id.value - 1].io;
}
```

`Open` 先验证事务和容量，再按 IP 地址族绑定临时端口。只有成功才追加。`Attach` 只登记已有 IO，拒绝重复引用。两条路径都在拿到有效编号后才订阅。假设第一次绑定失败，第二次成功，第二次返回的仍是 1。[DirectConnector::Gather](../../p2p/direct/direct_connector.cc#L5-L22) 也只在成功时递增奇数编号。

## 3. A 和 B 的 IPv4、IPv6 顺序相反，怎么配对？

**双栈**指一台机器同时支持 IPv4 和 IPv6。这里的“顺序相反”只说两端创建 Socket 的先后顺序。假设 A 和 B 各自成功打开两个 UDP Socket，准备尝试直连。每一行就是一个可以用来收发的本地地址和端口，代码里称为一个 Host 候选。

### 3.1 先看两端实际打开的端口

| 创建顺序 | A 的本地地址 | B 的本地地址 |
|---|---|---|
| 第一个，`SocketId = 1` | IPv4 · `192.168.1.10:51000` | IPv6 · `[fd00::20]:52001` |
| 第二个，`SocketId = 2` | IPv6 · `[fd00::10]:51001` | IPv4 · `192.168.1.20:52000` |

如果直接把表格同一行的两个 Socket 配在一起，A 的 IPv4 就会遇到 B 的 IPv6。**在这段直连代码里，IPv4 要找 IPv4，IPv6 要找 IPv6。** 所以 A 的第一个 Socket 应该配 B 的第二个。

### 3.2 A 为什么用 1 和 3 给路径编号？

A 发起连接，通过信令把自己的两个地址发给 B。[Gather](../../p2p/direct/direct_connector.cc#L5-L22) 从 1 开始给直连候选编号，每次加 2，偶数留给打洞。因此 A 发出的内容可以简写成：

```text
pair_id = 1    IPv4    192.168.1.10:51000
pair_id = 3    IPv6    [fd00::10]:51001
```

直连的编号按成功收集的先后顺序分配。换成 IPv6 先收集，它就拿到 1，后收集的 IPv4 拿到 3。A 不会把本地的 SocketId 发给 B。

### 3.3 B 如何找到同一地址族的 Socket？

先只跟踪 A 发来的第一条候选。B 在 `AnswerOffer` 的外层循环取到 `pair_id = 1` 和 IPv4 地址，接着在内层循环查自己的两个 Socket。

1. B 先检查自己的 1 号 Socket。它是 IPv6，地址族不匹配，执行 `continue`。
2. B 再检查自己的 2 号 Socket。它也是 IPv4，双方类型都是 Host，匹配成功。
3. B 保留自己的地址 `192.168.1.20:52000` 和本地 `SocketId = 2`，在应答中沿用 A 的 `pair_id = 1`。校验器初始化成功后，`break` 结束本次查找。

外层循环再取 A 的 IPv6 候选，这次 B 的第一个 Socket 就匹配了。假设两次初始化都成功，最终两端各自保存的对应关系如下。

| 双方共用的路径编号 | A 用哪个 Socket | B 用哪个 Socket |
|---|---|---|
| `pair_id = 1`，IPv4 | 1 号，端口 51000 | 2 号，端口 52000 |
| `pair_id = 3`，IPv6 | 2 号，端口 51001 | 1 号，端口 52001 |

如果 B 只有 IPv4，内层循环就找不到与 A 的 IPv6 候选匹配的 Socket。B 只在应答中返回编号 1 的 IPv4 地址，双方仍可尝试这条路径。

### 3.4 在 AnswerOffer 中跟踪第一条 IPv4 路径

下面的代码在 B 端执行。`remote` 是 A 发来的候选，`local` 是 B 正在检查的本地记录，`local.local` 是这条记录中的本地候选。

[traversal_flow.cc · L195–235](../../p2p/agent/traversal_flow.cc#L195-L235)

```cpp
void TraversalTask::AnswerOffer() {
  TraversalNegotiated reply;
  auto& req = std::get<NegotiateTraversal>(selection->payload);
  // ...
  std::vector<detail::CandidatePair> matched;
  matched.reserve(kMaxPairs);
  // 按请求方给出的候选顺序配对。双方收集 IPv4、IPv6 的顺序可能相反。
  for (auto remote : req.candidates) {
    for (auto& local : candidate_pairs) {
      // 地址族和候选类型必须同时匹配。当前本地候选不合适就继续找下一个。
      if (local.local.type != remote.type ||
          local.local.address.host().family() !=
              remote.address.host().family()) {
        continue;
      }
      detail::CandidatePair pair;
      // 以 IPv4 这次匹配为例，先复制 B 的本地候选，地址为 192.168.1.20:52000。
      pair.local = local.local;
      // 对外沿用 A 发来的路径编号 1。只改副本，不改变 B 的端口。
      pair.local.pair_id = remote.pair_id;
      // 对内保存 B 的 SocketId 2。以后 B 从这个 Socket 发送 IPv4 探测包。
      pair.socket = local.socket;
      // 远端目标仍是 A 通告的 192.168.1.10:51000。
      pair.remote = remote;
      pair.enabled = remote.type == CandidateType::Host;
      // 每一对独立生成挑战。失败时不写入应答，
      // 也不把半初始化的候选加入 matched。
      if (!pair.check.Start(remote.address).ok()) {
        continue;
      }
      // 应答只携带本端候选。带有 SocketId 和校验状态的完整记录留在本机。
      reply.listeners.push_back(pair.local);
      matched.push_back(std::move(pair));
      // 这个远端候选已经配好，只退出内层循环，继续处理下一个远端候选。
      break;
    }
  }
  // ...
  // 只保留已配对的记录，发送应答前先保存结果，便于重传时复用。
  candidate_pairs = std::move(matched);
  this->reply = std::move(reply);
  negotiated = true;
  services.signals.Send(PunchSignaling::Response(*selection, *this->reply));
}
```

A 的 [SendOffer](../../p2p/agent/traversal_flow.cc#L159-L192) 收到应答后，按编号 1 找回自己的 IPv4 候选，把 B 返回的地址设为探测目标。此时双方只约定了从哪里发、往哪里发，能否互通还要靠 UDP 验证。

### 3.5 B 收到编号 3 的 Probe，怎么知道该用哪个 Socket 回包？

B 的 [HandleHandshakePacket](../../p2p/agent/traversal_task.cc#L115-L131) 先检查事务号和令牌，再把握手包中的 `pair_id` 交给下面的函数。

[traversal_task.cc · L101–108](../../p2p/agent/traversal_task.cc#L101-L108)

```cpp
CandidatePair* TraversalTask::FindPair(uint64_t pair_id) {
  // 只在当前事务的候选对列表里找。这里即使只有两条记录，也可以找到编号 3。
  for (auto& pair : candidate_pairs) {
    // 比较记录里的编号，不能用 candidate_pairs[3] 访问数组。
    if (pair.local.pair_id == pair_id) {
      return &pair;
    }
  }
  // 当前还没有这条路径的记录，不能把包算到其他路径上。
  return nullptr;
}
```

沿 B 的 IPv6 记录查一次：

```text
Probe 携带 pair_id = 3
    ↓ FindPair(3) 查当前事务的候选对
pair.socket = 1
    ↓ pool.Find(SocketId{1}) 查 B 的本地端口池
B 的 IPv6 Socket，绑定地址为 [fd00::20]:52001
```

编号匹配后，B 还会核对实际收包的 Socket。假如这份编号 3 的 Probe 到了 B 的 2 号 Socket，`pair->socket != socket` 就成立，B 不会拿它更新 IPv6 路径的验证状态。只有收包端口匹配、来源和挑战值也通过检查，B 才会从 1 号 Socket 回复 Ack。

## 4. 沿一次握手发送找到实际端口

[traversal_task.cc · L278–300](../../p2p/agent/traversal_task.cc#L278-L300)

```cpp
coro::Task<void> TraversalTask::Send(CandidatePair& pair,
                                     HandshakePacketType type,
                                     Challenge value) {
  // 回复任务可能排队到取消之后才运行。此时直接退出，不再消耗预算。
  if (!live()) {
    co_return;
  }
  // 预算属于整个事务。多条路径、握手回复和重传都共用这个上限。
  if (attempts_ >= kSendBudget) {
    Fail(Reason::kProbeBudgetExhausted);
    co_return;
  }
  // 提交前扣一次尝试次数，即使底层发送失败也不会退回。
  ++attempts_;
  // 对端按协商后的 wire 识别事务，按 pair_id 找到自己的候选。
  auto packet =
      EncodeHandshakePacket({type, wire, token, pair.local.pair_id, value});
  // 池用本地 id 和 socket 验证归属。挂起期间，
  // 编码数组仍在本协程帧中。
  auto status =
      co_await pool.async_send(id, pair.socket, pair.check.peer(), packet);
  // 只有成功完成的发送计入 sent_packets，
  // 因此它可以小于 attempts_。
  if (status.ok()) {
    ++sent_packets;
    // 响应端以 ConfirmAck 发送成功为确认条件。挂起期间若已取消，
    // 就不再唤醒成功路径。
    if (type == HandshakePacketType::ConfirmAck && live()) {
      confirmed.trigger();
    }
  }
}
```

[socket_pool.cc · L55–73](../../p2p/socket_pool/socket_pool.cc#L55-L73)

```cpp
base::coro::Task<base::Status> SocketPool::async_send(TransactionId id,
                                                      SocketId socket,
                                                      base::SocketAddress to,
                                                      base::ConstBuffer bytes) {
  // 取回 IO 强引用。即使池随后释放条目，本次发送仍可持有它到操作结束。
  auto io = Find(socket);
  // 旧事务编号、未登记端口、地址族不匹配都在提交前返回错误。
  if (!io || id != transaction_ ||
      to.host().family() != io->local().host().family()) {
    co_return base::InvalidArgumentError("unregistered candidate");
  }
  // packet 引用缓冲区描述符，载荷仍由调用者持有，等待期间不能改写。
  base::Datagram packet{{&bytes, 1}, to};
  // 在这里挂起等待底层发送结果。限频日志只影响输出，不改变返回状态。
  auto result = co_await io->async_send(packet);
  if (!result.status.ok()) {
    BASE_LOG_EVERY_N_SEC(Warning, 5,
                         "Punch send failed: tx={} socket={} error={}",
                         id.ToString(), socket.value, result.status.ToString());
  }
  // 原样返回底层状态，交给上层决定是否计入成功发送。
  co_return result.status;
}
```

同时发起时，控制包里的 `wire` 可能与本地 `id` 不同。池用后者确认调用者属于本事务，再按 `pair.socket` 查 IO。`packet` 的编码字节留在上层发送协程帧，池的协程帧保留描述符和 IO 引用，直至异步发送结束。

## 5. 连接结束时，哪些 Socket 必须等到关闭？

[TraversalTask::Finish](../../p2p/agent/traversal_flow.cc#L397-L418) 仅在发布成功时传入获胜端口，其余路径传入空编号。

[socket_pool.cc · L75–92](../../p2p/socket_pool/socket_pool.cc#L75-L92)

```cpp
base::coro::Task<void> SocketPool::async_stop(SocketId published) {
  LOGI("SocketPool stopping: tx={} sockets={} published_socket={}",
       transaction_.ToString(), sockets_.size(), published.value);
  // 先收集需要等待的事件。事件可以独立保存，无需为等待继续持有 Socket。
  std::vector<std::shared_ptr<base::coro::Event>> events;
  for (size_t i = 0; i < sockets_.size(); ++i) {
    const auto& entry = sockets_[i];
    // 获胜端口已交付，不能等业务释放。落选端口则要区分自建和借用。
    // 自建端口都要等。借用端口仅在池持有最后一份 IO 引用时才等。
    if (i + 1 != published.value &&
        (!entry.borrowed || entry.io.use_count() == 1)) {
      events.push_back(entry.io->closed_event());
    }
  }
  // 一定先释放池里的强引用，否则最后一份引用会阻止关闭事件触发。
  sockets_.clear();
  // 清空事务身份后，等待期间新的 Open 或 Attach 也无法入池。
  transaction_ = {};
  // 所有端口都已开始释放。逐个等待事件，不会把端口的关闭动作串行化。
  for (auto& event : events) {
    co_await *event;
  }
  LOGI("SocketPool drained: closed_sockets={}", events.size());
}
```

| 池条目 | 要等 closed_event 吗 | 原因 |
|---|---|---|
| 获胜端口 | 否 | 已交付通道继续持有 |
| 未获胜的自建端口 | 是 | 事务负责排空 |
| 未获胜的借用端口 | 仅池持有最后一份 IO 引用时 | 缓存或其他通道可能继续使用 |

先保存关闭事件，再清空所有引用，最后挂起等待。如果仍握着最后一份 IO 引用就等关闭，关闭条件本身无法满足。可在 [tests/m3.cc](../../tests/m3.cc) 的 `ContextSockets`、`PoolLifecycle` 和 `SharedListener` 中分别观察订阅、池清理和跨事务复用。

---

**读完自测**　同一条路径在两端的 SocketId 为什么可以不同？

上篇 [003 NAT 检测](003-nat_detection_cn.md) · [源码学习目录](README.md) · 下篇 [005 双向验证](005-punch_validator_cn.md)
