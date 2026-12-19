# 005 控制报文与 ConnectivityCheck

上篇 [004 候选配对与 Socket 管理](004-candidates_and_sockets_cn.md) · [源码学习目录](README.md) · 下篇 [006 信令收发](006-signalling_codec_cn.md)

> **本篇先看什么**　先读第 3 节的 Start 和第 6 节的 OnProbe、OnAck，跟着第 6.1 节手算一次端口变化。再回到第 4、5 节看编解码和分发，性能实验留到第二遍。

给同一个校验器先送入正确 Ack，再送入有效 Probe，`verified()` 一定为真吗？如果第二个包来自同一 IP 的另一个端口，答案会变化。读完这一例，就能区分报文格式正确、事务匹配和双向验证完成这三个条件。

## 1. 共享端口收到一份报文，谁来处理？

![报文归属和双向证据分开判断](figures/005-punch_validator-architecture.svg)

[TraversalTask::Subscribe](../../p2p/agent/traversal_task.cc) 是调用入口。[编解码器](../../p2p/core/handshake.cc)和[校验器](../../p2p/core/handshake.cc) 分别回答“这些字节是否合法”和“这条路径的证据是否充分”。接收回调负责判断当前事务是否应处理这份数据。

一个共享监听端口可能对应多个 Peer。按事务筛选要先于状态修改。即使报文长度、魔数和事务都匹配，也必须检查会话令牌、候选编号和实际 Socket，才能更新该候选自己的校验器。

## 2. 为什么收到 Ack 还不能证明双向可达？

![双向验证是一组关于同一地址的证据](figures/005-punch_validator.svg)

图中的 A 和 B 是同一对端在同一个 IP 上的两个端口。左支先得到本方挑战的正确回显，右支先看到对端的挑战。虚线表示旧证据失效。**一个地址上的发出证据与另一个地址上的收到证据不能相加。**

如果只设计一个线性枚举，例如“已发 Probe → 已收 Probe → 已收 Ack”，就要额外处理 Ack 先到、对端 Probe 重发及端口发生变化。当前实现把“收到的对端挑战”存为可空值，把“本地挑战被正确回显”存为布尔值。两个字段能分别更新，也能在地址改变时只撤销失效的那一份。

### 2.1 每个候选对要保存哪些证据？

每个候选对都有独立的 `ConnectivityCheck`。它记录本地发出的挑战值、收到的对端挑战值，以及本地挑战是否被正确回显。调用方将已解码的报文交给它，读取 `verified()` 和 `peer()` 来判断这条路径是否可供选路。

例如，先从端口 5000 收到正确 Ack，又从端口 5001 收到首个有效 Probe。此时应向 5001 回复，但还需要从 5001 再收到正确 Ack。这个例子说明，校验时必须同时考虑报文内容和来源。下面先划清各层检查的职责。

### 2.2 从报文格式到双向可达，要过哪三层检查？

| 顺序 | 代码 | 判定范围 |
|---|---|---|
| 1 | [IsHandshakePacket、DecodeHandshakePacket](../../p2p/core/handshake.cc) | 是否属于保留格式，字段是否可解析 |
| 2 | [TraversalTask::HandleHandshakePacket](../../p2p/agent/traversal_task.cc) | 事务、令牌、候选对、实际 Socket、授权及选中状态是否匹配 |
| 3 | [ConnectivityCheck](../../p2p/core/handshake.h) | 对端挑战和本方挑战的回显是否来自同一个有效地址 |

编解码函数与校验类位于同一个 [Handshake 模块](../../p2p/core/handshake.h)。每个候选对通过 `pair.check` 保存自己的 `ConnectivityCheck`。它从调用者接收已解码的地址和挑战值，无需持有 Socket 或事务 ID。测试可以直接构造输入，无需启动网络线程。

[![一份 UDP 报文能否推进握手](figures/005-flow.svg)](figures/005-flow.svg)

[查看大图](figures/005-flow.svg)

## 3. 校验器如何得到初始地址和本地挑战值？

先看直连分支。映射分支在 TraversalTask::Activate 中初始化校验器。直连从响应方收到协商请求开始。假设 A 通告了一个候选，B 在 `AnswerOffer` 中找到兼容的本地候选。B 需要把 A 的地址交给这对候选自己的校验器，成功后才把本地地址写入应答。

[traversal_flow.cc · L195–235](../../p2p/agent/traversal_flow.cc#L195-L235)

```cpp
void TraversalTask::AnswerOffer() {
  TraversalNegotiated reply;
  auto& req = std::get<NegotiateTraversal>(selection->payload);
  // ...
  std::vector<detail::CandidatePair> matched;
  matched.reserve(kMaxPairs);
  // B 收到 A 的 Host 列表。每个候选独立配对，
  // 验证证据不能跨路径复用。
  for (auto remote : req.candidates) {
    for (auto& local : candidate_pairs) {
      // 只在类型和地址族相同的本地候选上初始化校验器。
      if (local.local.type != remote.type ||
          local.local.address.host().family() !=
              remote.address.host().family()) {
        continue;
      }
      detail::CandidatePair pair;
      pair.local = local.local;
      // 沿用 A 的线上编号，同时保存 B 自己的 SocketId，
      // 供收包时核对。
      pair.local.pair_id = remote.pair_id;
      pair.socket = local.socket;
      pair.remote = remote;
      pair.enabled = remote.type == CandidateType::Host;
      // Start 把 A 的地址设为初始目标，并为这对候选生成 B 的挑战值。
      if (!pair.check.Start(remote.address).ok()) {
        continue;
      }
      // 只有 Start 成功才向 A 通告本地地址。
      // 移动到 matched 的记录保留刚生成的挑战。
      reply.listeners.push_back(pair.local);
      matched.push_back(std::move(pair));
      break;
    }
  }
  // ...
}
```

A 的入口在 [SendOffer 的协商应答分支](../../p2p/agent/traversal_flow.cc)。它按 `remote.pair_id` 找回原候选，再调用 `pair->check.Start(remote.address)`。这里初始化失败会使整个事务以 `kSocketError` 结束。两端传入的始终是对方的地址，各自生成自己的挑战值。

[handshake.cc](../../p2p/core/handshake.cc)

```cpp
base::Status ConnectivityCheck::Start(base::SocketAddress expected) {
  // 先清空旧证据，即使本次启动失败，也不能沿用旧验证结果。
  *this = ConnectivityCheck{};
  if (!ValidAddress(expected)) {
    return base::InvalidArgumentError("invalid path");
  }
  // 每次启动都为本端产生新的挑战。后续 OnAck 只接受这个值的回显。
  auto status = base::FillSecureRandom(challenge_.bytes);
  if (!status.ok()) {
    return status;
  }
  // 先使用协商得到的地址。首个有效 Probe 可能把端口更新为获准的实际来源。
  peer_ = expected;
  return status;
}
```

`peer_` 起初来自信令，`challenge_` 是本方新生成的随机值。`received_` 保存对端第一次有效的挑战，`acknowledged_` 表示对端正确回显过本方的挑战。头文件中 `verified()` 的条件是 `received_ && acknowledged_`。

## 4. 一份 66 字节的 Probe 如何编码和解码？

### 4.1 从挑战值到报文字节

[TraversalTask::Probe](../../p2p/agent/traversal_task.cc) 从 `pair.check.challenge()` 取出刚才生成的 X，交给 `Send`。同一轮重试仍用 X，因此迟到的 Ack 也可以参与本轮验证。

[traversal_task.cc](../../p2p/agent/traversal_task.cc)

```cpp
coro::Task<void> TraversalTask::Send(CandidatePair& pair,
                                        HandshakePacketType type,
                                        Challenge value) {
  // ...
  // 发送 Probe 时 value 是本地挑战值，回复 Ack 时则原样回显对端挑战值。
  auto packet = EncodeHandshakePacket({type, wire, token, pair.local.pair_id, value});
  // 校验器保存当前目的地址，编码器只负责生成报文字节。
  // 等待期间 packet 由当前协程帧保活，底层只借用其中的字节。
  auto status =
      co_await pool.async_send(id, pair.socket, pair.check.peer(), packet);
  // ...
}
```

带着 X 进入 `EncodeHandshakePacket`，再从接收侧的 `DecodeHandshakePacket` 检查它怎样还原成 `m->value`。

[handshake.cc](../../p2p/core/handshake.cc)

```cpp
HandshakeBytes EncodeHandshakePacket(const HandshakePacket& p) {
  // 先将固定报头清零。直接序列化内存对象会引入结构体填充字节，
  // 整数的字节序也会随平台变化。
  HandshakeBytes b{};
  std::copy(kHandshakeMagic.begin(), kHandshakeMagic.end(), b.begin());
  b[4] = std::byte{1};
  b[5] = std::byte(p.type);

  // 四种报文均为 66 字节，长度字段的高字节保持为零。
  b[9] = std::byte(b.size());

  // 事务 ID 和令牌按原始字节串处理。
  // 将候选对 ID 转为网络字节序时，不要反转这两个字段。
  std::copy_n(p.transaction.bytes.begin(), 16, b.begin() + 10);
  std::copy_n(p.token.bytes.begin(), 16, b.begin() + 26);
  for (int i = 0; i < 8; ++i) {
    // 从最高有效字节开始写。例如写入 0x0102030405060708 时，
    // 偏移 42 处写 0x01，偏移 49 处写 0x08。
    b[42 + i] = std::byte((p.pair_id >> (56 - 8 * i)) & 255);
  }

  // 这个字段的含义由报文类型决定，可能是探测挑战值、
  // 选路随机数，或这两者各自的回显值。
  std::copy_n(p.value.bytes.begin(), 16, b.begin() + 50);
  return b;
}
```

偏移从 0 开始，区间含两端。整数使用网络字节序，ID 和随机值按原字节顺序复制。

| 字节 | 长度 | 字段 | 检查方式 |
|---|---:|---|---|
| 0～3 | 4 | Magic | ASCII `P2P3` |
| 4 | 1 | Version | 固定为 1 |
| 5 | 1 | Type | Probe=1、Ack=2、Confirm=3、ConfirmAck=4 |
| 6～7 | 2 | Flags | 全零 |
| 8～9 | 2 | Length | `00 42`，十进制 66 |
| 10～25 | 16 | Transaction | 协商后的 `wire` |
| 26～41 | 16 | Session Token | 与信令中的令牌一致 |
| 42～49 | 8 | Pair ID | 发起方在事务内分配的编号 |
| 50～65 | 16 | Value | 挑战、挑战回显、确认随机值或确认回显 |

[Codec 测试](../../tests/m3.cc) 用 `0x0102030405060708` 检查字节序，`b[42]` 为 `01`，`b[49]` 为 `08`。协议能编码的编号范围比事务允许的范围大。[AllowedCandidates](../../p2p/agent/traversal_flow.cc#L62-L78) 只接收 1、3 两个 Host 编号，[rounds::Valid](../../p2p/punch/punch_round.h) 则检查打洞用的偶数编号。

`DecodeHandshakePacket` 在读取固定偏移前先检查长度与 Magic，再检查版本、类型、保留位和声明长度，最后拒绝全零的事务、令牌、值或零编号。示例中的 `HandshakeBytes b{}` 很关键，保留位和长度高字节依赖零初始化。

### 4.2 解码时为什么先检查长度和魔数？

[handshake.cc](../../p2p/core/handshake.cc)

```cpp
std::optional<HandshakePacket> DecodeHandshakePacket(base::ConstBuffer b) {
  // 按下标读取前先检查报文长度，长度错误就立即返回。
  // 标志位和两个长度字节都必须符合第一版协议格式。
  if (!IsHandshakePacket(b) || b[4] != std::byte{1} || b[5] < std::byte{1} ||
      b[5] > std::byte{4} || b[6] != std::byte{} || b[7] != std::byte{} ||
      b[8] != std::byte{} || b[9] != std::byte(b.size())) {
    return {};
  }

  // 先将累加器清零，再逐字节移位合并。
  HandshakePacket p{};
  p.type = static_cast<HandshakePacketType>(b[5]);
  std::copy_n(b.begin() + 10, 16, p.transaction.bytes.begin());
  std::copy_n(b.begin() + 26, 16, p.token.bytes.begin());
  for (int i = 0; i < 8; ++i) {
    // 循环八次，按大端序还原 ID，结果与主机字节序无关。
    // 解码完成后才到活跃事务中查找该 ID。
    p.pair_id = (p.pair_id << 8) | std::to_integer<unsigned>(b[42 + i]);
  }
  std::copy_n(b.begin() + 50, 16, p.value.bytes.begin());

  // 拒绝用作占位符的零值。非零 ID 仍须匹配会话，
  // 且对应的候选对必须已在实际收包的套接字上启用。
  if (!p.pair_id || p.transaction.empty() || p.token.empty() ||
      p.value.empty()) {
    return {};
  }
  return p;
}

bool IsHandshakePacket(base::ConstBuffer b) {
  return b.size() == HandshakeBytes{}.size() &&
         std::equal(kHandshakeMagic.begin(), kHandshakeMagic.end(), b.begin());
}
```

以长度 5 的输入为例，`IsHandshakePacket` 的第一项就为假。短路求值同时避免比较不完整的 Magic 和读取 `b[5]`。长度 66 且 Magic 正确的输入会继续检查头部；若 `b[7]` 被置 1，`DecodeHandshakePacket` 返回空值，但入口已将这批字节认作保留格式。这个差异决定它会不会继续流向通道路由。

## 5. 共享端口如何找到这份 Probe 对应的候选？

[TraversalTask::Subscribe 注册的回调](../../p2p/agent/traversal_task.cc) 把本地套接字编号和刚收到的数据报一起传给 `HandleHandshakePacket`。这里有两个不同的问题。分发器需要知道这个包是否已经被消费，校验器需要知道它能否作为双向可达的证据。

[traversal_task.cc](../../p2p/agent/traversal_task.cc)

```cpp
bool TraversalTask::HandleHandshakePacket(
    coro::TaskGroup& replies,
    SocketId socket,
    const base::ReceivedDatagram& datagram,
    const std::function<bool(Address)>& allow) {
  // Subscribe 已完成长度和魔数筛选。共享端口可能登记了多个事务，
  // 先比较报头中的 16 字节事务号，给其他事务留下处理机会。
  if (!MatchesHandshakeTransaction(datagram.payload, wire)) return false;

  // 事务号命中只允许继续解码，并不授予改变状态或回复对端的权限。
  // 先拒绝结构错误和错误令牌，最后才读取时钟检查存活期限。
  auto m = DecodeHandshakePacket(datagram.payload);
  if (!m || !negotiated || m->token != token || !live()) return true;

  // 用候选对 ID 查找对应记录。本地列表可能已重新排序，
  // 不能直接将报文里的 ID 当作数组下标。
  auto* pair = FindPair(m->pair_id);
  // 早到的映射探测只记录来源，未激活时不能更新验证证据。
  // ...

  // 即使令牌有效，也不能把一个套接字上的验证结果用于另一个套接字。
  if (!pair || !pair->enabled || pair->socket != socket) {
    return true;
  }
  auto index = static_cast<size_t>(pair - candidate_pairs.data());

  // Prepare 锁定候选对后，其他候选对不能再影响结果，
  // 即便迟到的回复带有正确的挑战值。
  if (selected_pair_index && *selected_pair_index != index) {
    return true;
  }
  // ...
  return true;
}
```

这里有两次提前返回。长度或魔数不符时，Subscribe 的回调在 weak_task.lock() 前返回 false，普通业务包无需临时增加事务引用计数。格式匹配但线上事务号不符时，HandleHandshakePacket 返回 false，其他处理器仍有机会处理。同一事务的错误令牌则返回 true，表示本处理器已经消费该包。业务格式应避开长度为 66 且以 P2P3 开头的保留组合。

```cpp
inline bool MatchesHandshakeTransaction(base::ConstBuffer bytes,
                                    const TransactionId& transaction) {
  constexpr size_t kTransactionOffset = 10;  // 固定头之后紧跟事务号
  // 先核对长度。短路求值保证截断输入不会访问偏移 10 以后的区域。
  return bytes.size() == std::tuple_size_v<HandshakeBytes> &&
         std::equal(transaction.bytes.begin(), transaction.bytes.end(),
                    bytes.begin() + kTransactionOffset);
}
```

假设共享监听器有 8 个活动事务，合法报文命中最后一个。旧路径可能构造 8 个完整的 HandshakePacket，新路径只需对目标事务解码一次。前面 7 次仍然有分发和编号比较成本，所以遍历复杂度仍是线性的。这个例子描述操作次数，实际 CPU 收益取决于共享程度和报文组成。

[Codec 测试](../../tests/m3.cc) 覆盖四种控制包、事务号最后一字节不同和每一种截断长度。它验证的是快速筛选的边界。完整的包类型、保留位和非空字段仍由 DecodeHandshakePacket 判定。

收到有效控制包还需找到已启用的候选，实际收包 Socket 必须等于该候选登记的 Socket。选定路径后，同一事务其他候选上的控制包会被忽略。即使两条候选复用了同一端口，也不能互换挑战。

### 5.1 性能实验：提前比较事务号能节省多少 CPU 周期？

本机 Windows x64，MSVC 19.44，使用 `/O2`。固定一份合法的 66 字节 Probe，构造 N 个不同的事务号，目标事务排在最后。保持编解码器独立编译，用 QueryThreadCycleTime 记录当前线程消耗的周期，每组交替运行两条路径 9 轮，每轮 20 万次。下表列出三次独立运行各自中位数的范围。

| 处理器数 | 先解码后比较，周期/包 | 先比较后解码，周期/包 |
|---:|---:|---:|
| 1 | 61.4～62.9 | 54.4～56.7 |
| 2 | 99.8～104.3 | 63.4～64.2 |
| 8 | 394.1～410.6 | 90.0～93.1 |
| 16 | 677.8～719.2 | 158.4～165.5 |

下面是测试循环的核心逻辑，两个模板实例分别模拟调整前后的检查顺序。两条路径都必须返回同一个候选编号。

```cpp
template<bool filter>
unsigned dispatch(base::ConstBuffer bytes, const TransactionId* ids, int count) {
  for (int i = 0; i < count; ++i) {
    if (!IsHandshakePacket(bytes)) continue;  // 两个版本都检查长度与魔数
    // 开启预筛选时，事务号不匹配就跳过完整解码。关闭时在解码后再比较。
    if (filter && !MatchesHandshakeTransaction(bytes, ids[i])) continue;
    auto decoded = DecodeHandshakePacket(bytes);    // 统计完整解码带来的成本
    if (!decoded || (!filter && decoded->transaction != ids[i])) continue;
    return unsigned(decoded->pair_id);    // 累加并核对结果，防止循环被消去
  }
  return 0;
}
```

这是固定输入、最后一项命中的筛选实验。它不包括系统收包、弱引用、授权、网络等待和业务数据处理。实际负载中若大多为单事务或第一个处理器就命中，可节省的重复解码很少。不能把上表的比例直接换算为整个进程的 CPU 占用降幅。

### 5.2 如果 Probe 比反向请求先到，谁记下来源端口？

[PunchClient::Attempt](../../p2p/punch/punch_client.cc) 先发 UDP Probe，再请求对端反向探测。两次发送经过不同通道。假设响应端已回复 `ListenerSelected`，接下来 UDP 先到，`SendPunchPacketCone` 仍在路上。响应端知道自己的监听端口，却还没有从这次请求拿到获准的反向目标。

[![早到的 Probe 如何影响目标端口](figures/005-sequence.svg)](figures/005-sequence.svg)

[查看大图](figures/005-sequence.svg)

图中 P 代表同一个 IPv4 地址。早到的 Probe 由 [PunchConnector::Observe](../../p2p/punch/punch_connector.cc#L68-L80) 按轮次记录。只有该轮已经选好监听器、Socket 和 pair_id 都匹配时才保留第一次来源。此处没有保存借用的报文或挑战值。

[punch_server.cc · L40–103](../../p2p/punch/punch_server.cc#L40-L103)

```cpp
coro::Task<Reason> PunchServer::Serve(PunchContext& punch, PunchInbox& inbox) {
  auto reply = [&](PunchRequest& slot, TraversalPayload payload) {
    slot.result = std::move(payload);
    punch.signaling.Reply(*slot.message, *slot.result);
  };
  auto& selection = inbox.selection;
  co_await selection.ready;
  auto request = std::get<SelectPunchListener>(selection.message->payload);
  std::shared_ptr<PunchListener> listener;
  // ...
  // 从本轮选中的监听器取得事务内编号。
  auto socket = punch.core.AttachSocket(listener->io);
  // ...
  inbox.remote_nat = punch.remote_nat;
  inbox.listener_socket = socket;
  Candidate local{request.pair_id, listener->mapped,
                  CandidateType::ServerReflexive};
  reply(selection, ListenerSelected{local});
  // 等到反向请求才有声明地址。等待期间首个 Probe 可能已经到达。
  auto& batch = inbox.batch;
  co_await batch.ready;
  // ...
  // 保留 inbox 中的原始目标，另取一份副本作为本轮实际发送地址。
  auto remote = inbox.target;
  // 早到的 Probe 只能修正同一 IP 的端口。
  // 新来源未获授权时仍用原目标。
  if (inbox.observed && inbox.observed->host() == remote.address.host() &&
      punch.Allows(*inbox.observed)) {
    remote.address = *inbox.observed;
  }
  // 最终目标也必须通过授权。若事务已停止，短路求值会跳过 activate。
  if (!punch.Allows(remote.address) || !punch.core.running() ||
      !punch.activate(socket, local, remote, inbox.method)) {
    // 激活前置检查或激活本身失败时，向请求方回错并结束本轮，不启动反向探测。
    reply(batch, TraversalError{Reason::kInvalidCandidate});
    co_return Reason::kInvalidCandidate;
  }
  // ...
  reply(batch, PunchCompleted{});
  co_return Reason::kNone;
}
```

[Serve](../../p2p/punch/punch_server.cc) 从 `inbox.target` 取出反向请求对应的地址。只有同 IP 且获准的观测地址才会覆盖它，随后还会检查最终目标。调试时依次看 `inbox.target.address`、`inbox.observed` 和 `pair.check.peer()`。[Activate](../../p2p/agent/traversal_task.cc#L248-L267) 重新启动校验，首包只帮助确定目标，后续仍需收到有效 Probe 和 Ack。

## 6. Probe 和 Ack 到达顺序不同，校验状态怎么变？

[traversal_task.cc](../../p2p/agent/traversal_task.cc)

```cpp
bool TraversalTask::HandleHandshakePacket(
    coro::TaskGroup& replies,
    SocketId socket,
    const base::ReceivedDatagram& datagram,
    const std::function<bool(Address)>& allow) {
  // ...
  // 候选对和收包端口已经匹配。下面只更新这条路径的证据。
  auto& check = pair->check;
  // ...
  if (m->type == HandshakePacketType::Probe) {
    // ...
    // 通过来源策略后才交给校验器。返回 true 时回显对端的挑战值。
    if (check.OnProbe(datagram.peer, m->value)) {
      // 收包回调不能挂起。子任务按值拿走挑战，借用的候选对由外层回复组保护。
      replies.Spawn(&TraversalTask::Send, this, std::ref(*pair),
                    HandshakePacketType::Ack, m->value);
    }
  } else if (m->type == HandshakePacketType::Ack) {
    // Ack 只核对本地挑战的回显，不再回复另一份 Ack。
    check.OnAck(datagram.peer, m->value);
  } else if (datagram.peer == check.peer() && check.verified()) {
    // ...
  }
  // 两种到达顺序都要检查。只有发起方还未选路时才唤醒探测协程。
  if (initiator && !selected_pair_index && check.verified()) {
    // 事件只唤醒选路协程。最终使用哪一对，由 Confirm 再按顺序检查。
    verified.trigger();
  }
  return true;
}
```

读下面的实现时，先看什么情况下要给对端回复 Ack，再看什么情况下本端可以结束主动探测。一次 `OnProbe` 返回 true 就足以触发前者，后者还需要本地挑战被正确回显。

[handshake.cc](../../p2p/core/handshake.cc)

```cpp
bool ConnectivityCheck::OnProbe(base::SocketAddress from, Challenge value) {
  // 不能把反射回来的本地 Probe 当作对端挑战。
  // 更换 IP 也会超出该候选已获授权的范围。
  if (!ValidAddress(from) || from.host() != peer_.host() || value.empty() ||
      value == challenge_) {
    return false;
  }

  // 锁定后只有完全相同的重传才能再次触发 Ack。
  // 端口或挑战值有任何变化都要拒绝。
  if (received_) {
    return from == peer_ && value == *received_;
  }

  // Ack 可能先到。若随后发现端口变化，
  // 之前的 Ack 只能证明旧地址可达，必须丢弃。
  if (from != peer_) {
    acknowledged_ = false;
  }

  // 同时记录源地址、端口和挑战值。后续有效 Ack 必须来自这个地址和端口。
  peer_ = from;
  received_ = value;
  return true;
}
```

初次接收时，来源 IP 必须与协商地址相同。端口变化还要先经过 `HandleHandshakePacket` 中的 `allow` 授权。空挑战以及与本方挑战相同的值会被拒绝。首次有效 Probe 会锁定地址和挑战。之后只有地址和值都相同的重传可以再次得到 Ack，不允许中途换端口或替换挑战。

[handshake.cc](../../p2p/core/handshake.cc)

```cpp
void ConnectivityCheck::OnAck(base::SocketAddress from, Challenge echo) {
  // 仅收到正确的回显还不能判定验证成功。
  // 对端 Probe 到达前，独立的 received_ 标志可能仍未置位。
  // 只检查当前目标地址。若首次 Probe 已更新端口，
  // 旧端口的 Ack 在这里被忽略。
  if (from == peer_ && echo == challenge_ && !echo.empty()) {
    acknowledged_ = true;
  }
}
```

`OnAck` 只在来源等于当前 `peer_` 且回显正确时置位。错误 Ack 不会把此前的成功记录清零。真正会使旧确认失效的是首次有效 Probe 揭示了一个不同端口。

### 6.1 用 Codec 重放端口从 2000 变到 2001 的过程

下面重放 `Codec()` 的后半段。令 X 为本地随机挑战，Y 为对端挑战。初始地址 A 为 `127.0.0.1:2000`，实际来源 B 为 `127.0.0.1:2001`。假定上层已授权 B。

| 步骤 | 输入 | peer_ | received_ | acknowledged_ | verified() |
|---|---|---|---|---|---|
| 1 | Start(A) | A | 空 | false | false |
| 2 | Ack(A, X) | A | 空 | true | false |
| 3 | 另一 IP 的 Probe | A | 空 | true | false |
| 4 | Probe(B, Y) | B | Y | false | false |
| 5 | 旧端口 Ack(A, X) | B | Y | false | false |
| 6 | 错误回显 Ack(B, Y) | B | Y | false | false |
| 7 | Ack(B, X) | B | Y | true | true |
| 8 | 旧端口 Probe(A, Y) | B | Y | true | true |

第 4 步是关键。若沿用第 2 步的 Ack，就会把两个端口上的观测拼成同一条可达路径。实现要求 B 重新回显 X。第 8 步的 Probe 被拒绝，但已验证的 B 不受影响。

## 7. verified() 已经为真，为什么还要 Confirm？

[Confirm 的选路循环](../../p2p/agent/traversal_task.cc) 被唤醒后重新遍历候选。只有 `pair.check.verified()` 成立，才会尝试 `Prepare(i, nonce)`。事件本身没有记录触发它的候选下标。

单个校验器能回答本端是否拿到了足够的双向探测证据。它不知道对端最终选择的候选，也不知道本地路由能否创建。[010 并发打洞](010-punch_branches_cn.md) 中的 `Prepare`、`Confirm` 和 `ConfirmAck` 才处理这两件事。

若 `WrongToken` 测试超时，先在 `HandleHandshakePacket` 的事务检查处断下；此时很可能根本没有进入 `OnProbe`。若 `OneWay` 测试超时，分开观察两端的 `received_` 和 `acknowledged_`。这两种失败在业务层可能同样表现为 `kTimeout`，断点位置却不同。

---

**读完自测**　旧端口的 Ack 能否和新端口的 Probe 合并成双向证据？

上篇 [004 候选配对与 Socket 管理](004-candidates_and_sockets_cn.md) · [源码学习目录](README.md) · 下篇 [006 信令收发](006-signalling_codec_cn.md)
