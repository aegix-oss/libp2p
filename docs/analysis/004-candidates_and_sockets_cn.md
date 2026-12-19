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

第 1.1 节里，A 只提出了一个 IPv4 地址，给它分配了编号 1。现在 A 又成功打开了一个 IPv6 Socket。**第二个 Socket 在池里的编号是 2，为什么发给 B 的候选对编号却是 3？**

先看这笔连接还可能尝试什么。除了直接使用本地地址，双方还可以通过打洞尝试公网映射地址。两种路径可以同时探测，收到 Probe 时，任务会用同一个 [FindPair](../../p2p/agent/traversal_task.cc#L101-L108) 查找候选对。如果第二条直连和第一次普通打洞都叫 2，收到编号 2 的 Probe 时，光看编号就分不清该更新哪条路径。

所以当前实现把两种路径的编号分开。**直连用奇数，打洞用偶数。** 这样即使 A 负责提出直连地址、B 负责发起打洞，双方也能各自分配编号，不会重号。

| 谁在分配 | 这次准备尝试什么 | 使用的 `pair_id` |
|---|---|---|
| A 的直连分支 | 第一个成功收集的本地地址 | 1 |
| A 的直连分支 | 第二个成功收集的本地地址 | 3 |
| 打洞主动方 | 如果还要尝试普通打洞，首次申请监听器 | 2 |

如果这次只做直连，编号 2 就一直空着。看到 1 和 3，不能据此推断中间有一次失败，也不能推断两条路径的优先级。

**现在回到第 3.1 节，跟着 A 打开两次 Socket。** 假设 A 的池最初为空，IPv6 已开启，两个地址都绑定成功。

1. **第一次循环，处理 IPv4。** 池里登记了第一个 Socket，返回 `SocketId = 1`。此时 `Gather` 手里的 `pair_id` 初值也是 1。A 记下“路径 1 用本机 1 号 Socket”，然后把下一个直连编号加到 3。
2. **第二次循环，处理 IPv6。** 池里现在有两个 Socket，返回 `SocketId = 2`。但 `Gather` 上一次已经把 `pair_id` 加到了 3，所以 A 记下“路径 3 用本机 2 号 Socket”。
3. **A 发出协商请求。** [SendOffer](../../p2p/agent/traversal_flow.cc#L125-L131) 只把每条记录里的本地候选放进请求。B 能看到编号、类型和地址，A 用来查本地端口池的 `SocketId` 留在 A 自己手里。

```text
A 本地保存                          A 在同一份协商请求里发给 B
SocketId = 1  对应路径 1    →    pair_id = 1    Host    192.168.1.10:51000
SocketId = 2  对应路径 3    →    pair_id = 3    Host    [fd00::10]:51001
```

对照源码看，两个编号在 `add` 这一行第一次放到一起。第一个参数是池返回的 Socket 编号，第二个参数是准备通告给 B 的候选。

[direct_connector.cc · L5–22](../../p2p/direct/direct_connector.cc#L5-L22)

```cpp
void DirectConnector::Gather(Context& context,
                             const std::vector<base::IpAddress>& ips,
                             bool ipv6,
                             std::function<void(SocketId, Candidate)> add) {
  // 每次收集直连候选都从 1 开始。此时还没检查第一个地址是 IPv4 还是 IPv6。
  uint64_t pair_id = 1;
  for (auto ip : ips) {
    if (!ip.IsIPv4() && !ipv6) {
      // 禁用 IPv6 时直接跳过，下面的 pair_id += 2 不会执行。
      continue;
    }
    // 池独立分配 SocketId。本例中两次成功分别得到 1 和 2。
    auto socket = context.OpenSocket(ip);
    if (!socket.ok()) {
      // 绑定失败没有产生候选，下一个地址仍可使用当前的 pair_id。
      continue;
    }
    // 第二次执行到这里时，*socket 是本机 2 号 Socket，pair_id 已经是 3。
    add(*socket,
        {pair_id, context.pool.Find(*socket)->local(), CandidateType::Host});
    // 只有成功加入一条直连候选后，才前进到下一个奇数。
    pair_id += 2;
  }
}
```

**如果 IPv4 绑定失败，IPv6 还会拿到 3 吗？** 不会。第一次循环在 `continue` 处跳过了加 2 的语句，IPv6 成为第一个成功收集的候选，拿到 1。如果两个地址都成功，但把 IPv6 排在前面，那么 IPv6 拿到 1，IPv4 拿到 3。

接下来仍按第 3.1 节的原始顺序看 B 怎么应答。A 的 IPv4 候选编号是 1，而 B 的 IPv4 Socket 恰好是本地第 2 个。B 要沿用哪个编号，又要保留哪个编号？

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

## 4. B 为什么要从收到 Probe 的端口回包？

接着第 3.5 节，A 从自己的 IPv6 端口 `51001` 向 B 的 `52001` 发了一份探测包（Probe）。B 已经收到了，但站在 A 这边看，**包发出去以后，怎么知道它到过 B 的 52001 端口，回包又能顺利到达自己的 51001 端口？**

A 在 Probe 里放了一个自己生成的随机值，下面简写为 `X`。B 收到后，从刚才收包的 Socket 发回一份应答（Ack），把 `X` 原样带回来。这样 A 就能把这份应答和自己发出的探测对应起来。

```text
A 的 2 号 Socket                              B 的 1 号 Socket
[fd00::10]:51001                             [fd00::20]:52001
       │                                            │
       │ ─────── Probe（路径 3，挑战值 X）────────→    │
       │                                            │
       │ ←────── Ack  （路径 3，回显值 X）─────────    │
       │                                            │
```

假设 B 临时开了另一个 IPv6 Socket，从 `52002` 把同一个 `X` 发回来。A 能收到这个包，也能按编号 3 找到记录，但这条记录当前期望的对端是 `[fd00::20]:52001`。[OnAck](../../p2p/core/handshake.cc#L86-L90) 会同时核对来源地址（含端口）和回显值。**端口对不上，这次探测就得不到确认。**

### 4.1 B 怎么知道要回什么、从哪里回、回给谁？

第 3.5 节中，B 已经用 `FindPair(3)` 找到了自己的 IPv6 候选对。再往下看，收到 Probe 的代码直接把这条记录交给了发送任务。

[traversal_task.cc · L110–149](../../p2p/agent/traversal_task.cc#L110-L149)

```cpp
bool TraversalTask::HandleHandshakePacket(
    coro::TaskGroup& replies,
    SocketId socket,
    const base::ReceivedDatagram& datagram,
    const std::function<bool(Address)>& allow) {
  // ... 解码握手包，按编号 3 找到 pair，确认收包的是 B 的 1 号 Socket。
  auto& check = pair->check;
  if (m->type == HandshakePacketType::Probe) {
    // ... 如果来源地址与协商地址不同，先检查 IP 和授权。
    // 本例收到来自 A 的 [fd00::10]:51001 的 Probe，挑战值为 X。
    if (check.OnProbe(datagram.peer, m->value)) {
      // 沿用刚才找到的候选对。回复类型改为 Ack，挑战值仍用 A 发来的 X。
      replies.Spawn(&TraversalTask::Send, this, std::ref(*pair),
                    HandshakePacketType::Ack, m->value);
    }
  }
  // ...
}
```

把这次传给 `Send` 的参数展开，就能看出 B 为什么不用重新选端口。

| 发送时要决定什么 | 从哪里取值 | 这次的结果 |
|---|---|---|
| 回什么包 | `type` 和 `value` | Ack，原样带回 X |
| A 收到后按哪个编号查找 | `pair.local.pair_id` | 路径 3 |
| B 从哪里发 | `pair.socket` | B 的 1 号 Socket，绑定在 `[fd00::20]:52001` |
| 发给谁 | `pair.check.peer()` | A 的 `[fd00::10]:51001` |

### 4.2 路径编号 3 和 Socket 编号 1 分别用在哪里？

看下面两行调用就能分清。第一行 `EncodeHandshakePacket` 把路径编号 3 写进包里，留给 A 读取。第二行 `pool.async_send` 把 Socket 编号 1 交给 B 自己的端口池，用它找到负责发送的 Socket。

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

### 4.3 端口池怎样把 Ack 发出去？

代入上面的值，`Find(1)` 取回 B 已经绑定在 `52001` 的 IPv6 Socket。随后端口池检查事务归属和地址族，把 A 的地址与 Ack 字节组装成一个 UDP 数据报，交给这个 Socket 发送。

如果误传了 B 的 2 号 Socket，会发生什么？第 3.1 节里它绑定的是 IPv4 地址，而目标 `[fd00::10]:51001` 是 IPv6 地址。下面的地址族检查会直接返回错误，数据报根本发不出去。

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

### 4.4 B 发送成功，A 就能使用这条路径了吗？

还不能。假设 Ack 在途中丢了，B 的 `sent_packets` 仍然可能加 1，A 却一直等不到自己的 `X`。把这次回包从两端分别看，就能分清三个进度。

1. **B 发出了 Ack。** 底层发送返回成功，B 记一次成功发送。这里发的是 `Ack`，不会触发上面代码里的 `confirmed`。
2. **A 收到了匹配的 Ack。** A 按路径 3 找到自己的记录，核对收包 Socket、来源地址和 `X` 后，记录自己的 Probe 得到了回应。
3. **A 还要收到 B 主动发来的 Probe。** 这两份包可以先后到达。只有两项检查指向同一个对端地址，A 才能把这条路径列入可选范围。具体过程见 [005 双向验证](005-punch_validator_cn.md)。

假设 A 选中了通过验证的 IPv6 路径 3，双方完成最终确认，并把这条路径交给业务通道。**剩下的两个 IPv4 Socket 还会留作备用吗？**

不会。本例中，A 的 1 号和 B 的 2 号 IPv4 Socket 都是为这次建连新开的。两端在建连收尾时各自释放它们，并等待关闭完成。选中的两个 IPv6 Socket 则由业务通道继续使用。下面的[第 5 章](#5-建连完成后哪些-socket-必须等到关闭)会对照两端的端口池，说明代码如何区分这两种情况。

## 5. 建连完成后，哪些 Socket 必须等到关闭？

### 5.1 A 把端口池清空了，业务还能从 51001 发数据吗？

能。先只看 A。建连时，A 打开了两个 Socket。现在业务要从 IPv6 端口 `51001` 发送第一份数据，IPv4 端口 `51000` 已经用不上了。可翻到 [SocketPool::async_stop](../../p2p/socket_pool/socket_pool.cc#L75-L92) 却会发现，代码最后执行的是 `sockets_.clear()`，连 2 号 Socket 的记录也一起删了。**谁还记得该用哪个 Socket 发数据？**

答案在清理之前。A 选中路径 3 时，已经为它创建了业务通道 `TransportChannel`。端口池和通道都用 `shared_ptr` 保存同一个 Socket。可以把它理解成两处各有一份引用，**只要还有一份引用在，底层 Socket 就不会因为清空端口池而关闭。**

假设业务保留了通道，此时也没有其他操作在使用这两个 Socket。只画 A 这一端，看看清理前后谁还持有它们。

```text
清空前
    端口池的 1 号条目 ──────→ IPv4 Socket（51000）
    端口池的 2 号条目 ────┐
                       ├──→ IPv6 Socket（51001）
    业务通道的 io ───────┘

清空后
    端口池已空               IPv4 Socket（51000）失去最后一份引用，开始关闭
    业务通道的 io ─────────→ IPv6 Socket（51001）继续收发数据
```

### 5.2 业务通道是什么时候拿到 2 号 Socket 的？

沿着 A 选中路径 3 的过程往回看，有三个关键动作。

1. [Prepare](../../p2p/agent/traversal_task.cc#L304-L324) 从路径 3 的记录里读到 `pair.socket = 2`，调用 `pool.Find(2)` 取出已绑定到 `51001` 的 Socket。它用这个 Socket 创建通道，暂存在 `pending`，等待最终确认。
2. 在上一步调用的 [TransportChannel::Create](../../p2p/core/transport_channel.cc#L57-L60) 里，`s->io = io` 把 Socket 的引用保存在通道内部。通道以后可以直接使用它，不用再拿编号 2 回池里查。
3. 确认成功后，[Publish](../../p2p/agent/traversal_flow.cc#L365-L375) 把 `pending` 移到 `result.channel`，通过成功回调交给业务。等回调返回，建连任务才开始清理端口池。

再看把交付和清理串起来的 [Finish](../../p2p/agent/traversal_flow.cc#L397-L418)。

```cpp
coro::Task<void> TraversalTask::Finish() {
  // 默认是空编号，表示没有 Socket 交给业务。
  SocketId winner;
  if (published) {
    // 选中路径 3。取出它在 A 本机的 Socket 编号 2。
    winner = candidate_pairs[*selected_pair_index].socket;
    // 把已经建好的通道交给业务，此时端口池还在。
    Publish();
  } else {
    // 建连失败或取消，先放掉尚未交付的通道对 Socket 的引用。
    pending.reset();
    // ... 记录失败原因，通知调用方。
  }
  // 成功时 A 传入 2，B 传入 1。两端各自清理自己的池。
  co_await pool.async_stop(winner);
}
```

这里有个容易误读的地方。既然通道已经保住了 2 号 Socket，**为什么还要把 `winner = 2` 传给端口池？** 因为池还要决定等谁关闭。如果把 2 号也列入等待名单，只要业务还在用这条通道，`Finish()` 就一直无法返回。

### 5.3 A 怎样只等 51000 关闭？

`Finish` 传进来的 `winner`，在下面的函数里叫 `published`。先用 A 的两个自建 Socket 跑一遍，此时两条记录的 `borrowed` 都是 `false`。

| 循环到哪一项 | 本机编号 `i + 1` | 与 `published = 2` 比较 | 加入等待名单吗 |
|---|---|---|---|
| `sockets_[0]`，IPv4 端口 51000 | 1 | `1 != 2` 成立 | 加入，保存 51000 的关闭事件 |
| `sockets_[1]`，IPv6 端口 51001 | 2 | `2 != 2` 不成立 | 跳过，业务正在用 |

这里保存的**关闭事件**可以单独保留。它让任务能等到端口关闭，又不会因为等待而多持有一份 Socket 引用。

[socket_pool.cc · L75–92](../../p2p/socket_pool/socket_pool.cc#L75-L92)

```cpp
base::coro::Task<void> SocketPool::async_stop(SocketId published) {
  LOGI("SocketPool stopping: tx={} sockets={} published_socket={}",
       transaction_.ToString(), sockets_.size(), published.value);
  // 第一步，列出要等的关闭事件。此时还没有释放任何 Socket。
  std::vector<std::shared_ptr<base::coro::Event>> events;
  for (size_t i = 0; i < sockets_.size(); ++i) {
    const auto& entry = sockets_[i];
    // 数组下标从 0 开始，SocketId 从 1 开始，所以用 i + 1 比较。
    // A 的 1 号是未选中的自建端口，加入名单。2 号已交付，跳过。
    if (i + 1 != published.value &&
        (!entry.borrowed || entry.io.use_count() == 1)) {
      events.push_back(entry.io->closed_event());
    }
  }
  // 第二步，两条记录都删掉。51000 开始关闭，通道仍持有 51001。
  sockets_.clear();
  // 清空事务身份后，等待期间新的 Open 或 Attach 也无法入池。
  transaction_ = {};
  // 第三步，A 的名单里只有 51000 的关闭事件，不必等业务结束。
  for (auto& event : events) {
    co_await *event;
  }
  LOGI("SocketPool drained: closed_sockets={}", events.size());
}
```

### 5.4 没看到 async_stop 调用 Close，51000 到底是谁关的？

再跟一步。A 执行 `sockets_.clear()` 时，1 号 Socket 失去了最后一份引用，于是执行 [SharedUdpSocket 的析构函数](../../p2p/core/shared_udp_socket.cc#L21-L51)。真正调用 `Close()` 的地方就在这里。

```cpp
SharedUdpSocket::~SharedUdpSocket() {
  // ... 跳过未成功取得底层 Socket 的情况，记录本地端口。
  auto* raw = socket_.get();
  // 发起关闭。此时还不能断定底层已完成清理。
  raw->Close();
  // 把底层 Socket 和关闭事件交给回调，等异步关闭结束。
  auto status = raw->WaitClosed([socket = std::move(socket_),
                                 closed_event = closed_event_,
                                 port](base::Status result) mutable {
    // 先释放底层 Socket，再通知等待它的端口池。
    socket.reset();
    // ... 根据 result 记录关闭结果。
    closed_event->trigger();
  });
  // ... 检查等待回调是否注册成功。
}
```

这也解释了为什么必须**先保存事件，再清空池，最后等待事件**。试着把后两步调换一下。A 如果先等 51000 关闭，池里的 1 号条目就还在。它一直持有 Socket，析构函数就不会执行。没人调用 `Close()`，A 等的事件也就永远不会触发。

回到这次连接，B 也执行同样的流程，只是编号相反。等两端各自的 `Finish()` 返回时，A 的 IPv4 端口 `51000` 和 B 的 IPv4 端口 `52000` 已完成清理。业务继续使用的仍是刚才验证过的那对 IPv6 端口，A 用 `51001`，B 用 `52001`。

### 5.5 如果建连失败，或者端口是借来的呢？

**情况一，A 在最终确认前取消了建连。** 即使已经为 2 号 Socket 创建了临时通道，`Finish` 也会先执行 `pending.reset()`。此时 `winner` 仍是空编号，两个自建 Socket 都会进入等待名单。池一次性释放两份引用，再等两个关闭事件都到达。

**情况二，A 通过第 2.1 节的 `Attach` 借用了一个打洞监听端口，最后仍选中了 IPv6 直连。** 这个借来的端口没被选中，但监听池可能还要用它接收下一笔请求。此时再看第 5.3 节条件里的 `!entry.borrowed || entry.io.use_count() == 1`。

| 未选中的端口 | 清理前谁还持有它 | 本次建连要等它关闭吗 |
|---|---|---|
| 自建的 IPv4 端口 | 本事务的池，可能还有未完成的操作 | 要。即使操作尚未结束，也要等最后一份引用释放、关闭完成 |
| 借来的监听端口 | 本事务的池和监听池都持有 | 不等。本事务只释放自己这一份，监听池可以继续收包 |
| 借来的监听端口 | 监听池已经放手，只剩本事务的池 | 要。`use_count() == 1`，清空池就会触发关闭 |

### 5.6 怎么验证池已经空了，选中的 Socket 却还在？

看 [PoolLifecycle 测试](../../tests/m3.cc#L567-L593)。它把第一个 Socket 当作获胜者，用局部变量 `winner` 模拟业务持有的那份引用。重点看 `async_stop` 返回后的三处检查。

1. [第 587 行](../../tests/m3.cc#L587)检查两个关闭事件。第二个 Socket 已经关闭，第一个还开着。
2. [第 588 行](../../tests/m3.cc#L588)再去池里查，两个编号都查不到了。可见从池里删除记录和关闭 Socket 是两件事。
3. [第 591–592 行](../../tests/m3.cc#L591-L592)执行 `winner.reset()`，放掉最后一份引用，这时才等到第一个 Socket 关闭。

借用端口也有对应的例子。[ContextSockets](../../tests/m3.cc#L554-L565) 在池退出后才释放外部持有的 Socket，[SharedListener](../../tests/m3.cc#L595-L609) 则演示了第一条通道仍在使用时，如何用同一个监听端口建立下一条连接。

---

**读完自测**　同一条路径在两端的 SocketId 为什么可以不同？

上篇 [003 NAT 检测](003-nat_detection_cn.md) · [源码学习目录](README.md) · 下篇 [005 双向验证](005-punch_validator_cn.md)
