# 011 三种打洞算法、候选编号与多轮尝试

[上篇 010](010-peer_conn_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 012](012-signalling_codec_cn.md)

日志中 pair_id 从 10 变成 12，随后又变成 18。哪个变化表示换了一轮？先看算法怎样构造反向请求，再按编号还原调度过程。

## 1. 模块框架

```mermaid
flowchart LR
  D[PunchDecision] --> C[PunchConnector]
  C --> A[主动端 Attempt]
  C --> S[响应端 Serve]
  A --> M[ResolveMapping]
  M --> R[构造反向请求]
  R --> T[Target 检查参数]
  S --> T
  T --> V[授权与 Activate]
  V --> U[UDP 双向验证]
```

[策略选择](006-traversal_signaling_cn.md) 确定方法和主动端。[Connector](../../p2p/punch/punch_connector.cc) 控制轮次与锁。[算法函数](../../p2p/punch/algorithms/algorithms.h) 负责生成请求或还原目标。最终仍由 [ConnectivityCheck](005-punch_validator_cn.md) 验证路径。

## 2. 一次反向请求提供什么信息

| 方法 | 主动端提供 | 响应端如何取目标 |
|---|---|---|
| [ConeToCone](../../p2p/punch/algorithms/cone.cc) | pair_id、映射地址和批次参数 | 匹配当前编号，要求每批 1 包、1～16 批、间隔 50～500 ms |
| [SymToCone](../../p2p/punch/algorithms/sym_to_cone.cc) | 监听地址、单个公网 IPv4、基准端口和方向 | EasySym 按方向预测一步，其他类型先用给出的映射 |
| [EasySymToEasySym](../../p2p/punch/algorithms/both_easy_sym.cc) | 已预测的本端目标地址 | 直接使用该目标，要求单 Socket、非零端口、等待时间为 0 |

## 3. 从调用方进入源码

### 3.1 谁做端口预测

[sym_to_cone.cc · L3–19](../../p2p/punch/algorithms/sym_to_cone.cc#L3-L19)

```cpp
std::optional<Address> Predict(Address mapped, NatType type) {
  // 当前预测算法只接受带有效端口的 IPv4 映射。无法预测时返回空结果。
  if (!mapped.host().IsIPv4() || !mapped.port()) {
    return {};
  }
  // 用较宽的有符号整数做加减，先检查边界再转回 16 位端口。
  int port = mapped.port();
  // EasyInc 从刚观测的端口向上试一步，
  // 例如 41000 变成 41001。
  if (type == NatType::SymmetricEasyInc) {
    ++port;
  } else if (type == NatType::SymmetricEasyDec) {
    // EasyDec 则向下试一步。普通 Symmetric 没有可用方向，
    // 不能凭空猜一个。
    --port;
  } else {
    return {};
  }
  // 拒绝 65535 加一或 1 减一，避免回绕到无效端口或完全不同的目的地。
  if (port < 1 || port > 65535) {
    return {};
  }
  // 预测只改变端口。地址能否使用，还需上层授权并完成 UDP 验证。
  return Address(mapped.host(), static_cast<uint16_t>(port));
}
```

设 A 的映射端口为 41000，类型为 EasyInc。单侧对称时 A 发送基准 41000，B 根据协商的类型核对方向后得到 41001。若 A 只有普通 Symmetric 分类，B 不推断增减，后续可结合获准的同 IP 早到观测修正目标。

[both_easy_sym.cc · L3–28](../../p2p/punch/algorithms/both_easy_sym.cc#L3-L28)

```cpp
std::optional<ReverseRequest> RunBothEasyClient(Candidate& local,
                                                Candidate& remote,
                                                NatType own,
                                                NatType peer) {
  // 从本端映射预测下一次对外端口。这个值随后发给对端，供其反向探测。
  auto next = Predict(local.address, own);
  // 对端的分配方向可能相反，因此目标端口必须使用对端的 NAT 类型计算。
  auto target = Predict(remote.address, peer);
  // 两侧预测全部成功才改写候选，避免失败后留下只更新了一半的状态。
  if (!next || !target) {
    return {};
  }
  // 保留本轮编号并标为 Predicted，客户端会重新授权变更后的远端地址。
  local = {local.pair_id, *next, CandidateType::Predicted};
  remote = {remote.pair_id, *target, CandidateType::Predicted};
  // 反向请求携带本端已经算好的端口。当前方法使用一个 Socket，
  // 等待时间为 0。
  return ReverseRequest{
      Operation::SendPunchPacketBothEasySym,
      SendPunchPacketBothEasySym{1, next->host(), next->port(), 0}};
}
std::optional<Candidate> RunBothEasyServer(
    const SendPunchPacketBothEasySym& job,
    uint64_t pair) {
  // 响应端只接受当前实现能够执行的参数组合。无效任务不能进入探测循环。
  if (job.udp_socket_count != 1 || !job.public_ip.IsIPv4() ||
      !job.dst_port_num || job.wait_time_ms != 0) {
    return {};
  }
  // 直接采用请求中的最终端口。若发送方已从 41000 推到 41001，
  // 再加一次就会错位。
  return Candidate{pair, Address(job.public_ip, job.dst_port_num),
                   CandidateType::Predicted};
}
```

若 B 也可预测且为 EasyDec，映射为 52000，A 会同时算出本地 41001 和远端 51999。发给 B 的字段已经是 41001，再递增一次就会错过端口。65535 递增或 1 递减均失败。预测只产生候选，不能替代地址授权或双向验证。

### 3.2 哪些端口能使用应用映射

[punch_mapping.cc · L5–39](../../p2p/punch/punch_mapping.cc#L5-L39)

```cpp
base::coro::Task<std::optional<Address>> ResolveMapping(
    PunchContext& punch,
    const SharedUdpSocket::Ptr& io,
    unsigned round,
    bool prefer_mapping,
    std::optional<base::Timestamp>* expires) {
  // 先清除旧租约的期限。只有命中新租约时才重新赋值。
  if (expires) {
    expires->reset();
  }
  // 只有当前方法偏好外部映射且应用提供查询函数时才查租约。
  if (prefer_mapping && punch.mapping) {
    // 用刚绑定的完整本地地址查找，不能沿用另一个临时端口的映射。
    auto lease = punch.mapping(io->local());
    // 外部地址必须是有效 IPv4。租约到期时间与本地单调时钟比较，
    // 等于当前时刻也算过期。
    if (lease && lease->external.host().IsIPv4() &&
        ValidAddress(lease->external) &&
        lease->expires > base::Clock::Get()->Now()) {
      // 监听池需要到期时间来判断能否复用。
      // 只取映射的调用方可以不传 expires。
      if (expires) {
        *expires = lease->expires;
      }
      // 命中有效租约后立即返回，避免为同一个绑定端口再发 STUN 请求。
      co_return lease->external;
    }
  }

  // 没有可用租约就走 STUN。第 0、1 轮从首个服务器开始，
  // 第 2 轮从第二个开始。
  const unsigned offset = round > 1 ? round - 1 : 0;
  // 每轮最多遍历一遍列表。用取模绕回开头，换首选服务器时仍保留后备目标。
  for (size_t i = 0; i < punch.servers.size() && punch.core.running(); ++i) {
    auto server = punch.servers[(i + offset) % punch.servers.size()];
    // 使用本轮实际发包的 IO 做 Binding，40 ms 是初始等待间隔。
    auto result = co_await Bind(io, server, ChangeRequest::None, server, 40);
    // 只采信有效的 IPv4 映射。当前服务器失败时继续检查后备服务器。
    if (result.message && result.message->mapped &&
        result.message->mapped->host().IsIPv4() &&
        ValidAddress(*result.message->mapped)) {
      co_return result.message->mapped;
    }
  }
  // 任务停止或所有服务器都未给出可用映射时，交给上层决定如何结束分支。
  co_return std::nullopt;
}
```

[客户端](../../p2p/punch/punch_client.cc#L13-L36) 只在普通打洞时优先查询本机租约。[监听端](../../p2p/punch/punch_server.cc#L46-L63) 还要看请求偏好，双 EasySym 不使用租约。查询键是实际绑定的本地地址，外部地址必须是有效 IPv4，且单调时钟尚未到期。没有合适租约时按轮次轮换首选 STUN 服务器，保留其他服务器作为后备。配置租约回调不会跳过协商时对 IPv4 和 STUN 配置的要求。

### 3.3 超时重传、Busy 重试和下一轮

[rounds::Pair](../../p2p/punch/punch_round.h) 使用 `2 + 8 × round + 2 × retry`，每轮保留四个偶数。`Index` 通过 `（id − 2）整除 8` 找到收件槽。

| 轮次 | 首次 | 三次 Busy 重试 | 何时使用 |
|---|---|---|---|
| 0 | 2 | 4、6、8 | 普通打洞。对称前的普通试探只调用一次 Attempt，使用 2 |
| 1 | 10 | 12、14、16 | 默认的对称轮 |
| 2 | 18 | 20、22、24 | 启用多轮时 |
| 3 | 26 | 28、30、32 | 启用多轮时的最后一轮 |

信令等待超时会重发同一 request_id、同一 pair_id。10 → 12 表示首个选择遇到 Busy 后换编号，12 → 18 才进入下一轮。中间轮的反向批次正常结束可以推进，普通错误直接返回，最后一轮保留探测直到上层取消。

[punch_connector.cc · L102–150](../../p2p/punch/punch_connector.cc#L102-L150)

```cpp
coro::Task<Reason> PunchConnector::Connect(PunchContext& punch,
                                           PunchDecision decision) {
  if (decision.method == PunchMethod::None) {
    co_return Reason::kUnsupported;
  }
  // 对端主动时转入响应流程，不进入下面的客户端重试循环。
  if (decision.active_peer != local_) {
    co_return co_await Serve(punch, decision);
  }
  auto& core = punch.core;
  // 这里只处理主动端。普通打洞使用第 0 轮，对称方法从第 1 轮开始。
  const bool symmetric = decision.method != PunchMethod::ConeToCone;
  if (symmetric && decision.cone_first) {
    // 试探和后续对称轮共用总期限，因此窗口按当前剩余时间计算。
    auto remaining =
        (core.deadline - base::Clock::Get()->Now()).ToMilliseconds();
    // 不足 300 ms 就跳过普通试探。否则最多使用剩余时间的三分之一，
    // 上限 800 ms。
    if (remaining >= 300) {
      auto window = base::TimeDelta::FromMilliseconds(
          remaining > 2400 ? 800 : remaining / 3);
      // 普通尝试与计时器竞争，窗口耗尽就撤销该尝试。上层若已选路，会终止整个分支。
      co_await coro::anyOf(client_.Attempt(punch, rounds::Pair(0),
                                           PunchMethod::ConeToCone, false),
                           core.executor.WaitFor(window));
    }
  }
  // 普通方法只跑第 0 轮。未启用扩展时对称方法只跑第 1 轮，
  // 启用后最多跑到第 3 轮。
  unsigned last = symmetric ? (multi_ ? rounds::kCount - 1 : 1) : 0;
  for (unsigned i = symmetric ? 1 : 0; i <= last; ++i) {
    // 外层 i 分配新轮次，内层 retry 只在当前轮遇到 Busy 时递增。
    for (unsigned retry = 0;; ++retry) {
      SymPunchLock::Lease lease;
      if (symmetric) {
        // 共享锁串行安排对称尝试，减少本机多个任务同时改变端口分配顺序的机会。
        lease = co_await lock_.Lock();
      }
      // 等锁也消耗时间。恢复后重新检查任务与总期限，不能继续使用等待前的判断。
      if (!core.running() || base::Clock::Get()->Now() >= core.deadline) {
        co_return Reason::kCancelled;
      }
      // Pair 同时编码轮次和重试次数。最后一轮需要保持探测直到上层选路。
      auto reason = co_await client_.Attempt(punch, rounds::Pair(i, retry),
                                             decision.method, i == last);
      // 先释放锁再处理结果，避免整个退避期间其他对称任务也无法前进。
      lease.reset();
      // 成功退出内层重试循环。中间批次完成时可继续下一轮，
      // 仍需独立的 UDP 验证。
      if (reason == Reason::kNone) {
        break;
      }
      // 仅 Busy 允许同轮再试。首次尝试之外最多重试三次，
      // 其他错误直接交还上层。
      if (reason != Reason::kBusy || retry >= rounds::kRetries) {
        co_return reason;
      }
      // 三次退避分别为 100、200、400 ms。若等待结束已到总期限，
      // 就直接返回超时。
      auto delay = base::TimeDelta::FromMilliseconds(100 << retry);
      if (base::Clock::Get()->Now() + delay >= core.deadline) {
        co_return Reason::kTimeout;
      }
      co_await core.executor.WaitFor(delay);
    }
  }
  co_return Reason::kNone;
}
```

`cone_first` 只有在剩余至少 300 ms 时试探，窗口为剩余时间的三分之一，上限 800 ms。对称尝试获取 `SymPunchLock`，返回后先释放锁再决定是否退避。Busy 依次等待 100、200、400 ms，不能越过事务截止时间。

### 3.4 为什么后一轮不能随意提前

[punch_connector.cc · L6–66](../../p2p/punch/punch_connector.cc#L6-L66)

```cpp
bool PunchConnector::HandleMessage(PunchSignaling& signaling,
                                   PunchDecision decision,
                                   TraversalMessage m) {
  // ...
  auto reject = [&](Reason reason) {
    signaling.Reply(m, TraversalError{reason});
    return false;
  };
  const bool selecting = m.type == Operation::SelectPunchListener;
  auto index = current_;
  // 监听选择请求决定本轮编号，反向批次走下面的 else 分支。
  if (selecting) {
    auto* req = std::get_if<SelectPunchListener>(&m.payload);
    if (!req || !rounds::Valid(req->pair_id)) {
      return reject(Reason::kInvalidCandidate);
    }
    index = rounds::Index(req->pair_id);
    // ...
    // 收到第 2、3 轮的监听选择时，本地也必须已经确认对端支持多轮。
    if (index > 1 && !multi_) {
      return reject(Reason::kUnsupported);
    }
    // 仅为第一次到达的选择请求分配资源。已登记的请求交给后面的重传逻辑。
    if (!inbox_[index].selection.message) {
      // 不允许倒退或跳过一轮。额外轮还必须看到前一轮已成功结束反向批次。
      if (index < current_ || index > current_ + 1 ||
          (index > 1 &&
           (!inbox_[index - 1].batch.result ||
            !std::holds_alternative<PunchCompleted>(
                *inbox_[index - 1].batch.result) ||
            // 新选择的请求号还要晚于上一个批次，防止迟到的旧请求被当成下一轮。
            m.request_id <= inbox_[index - 1].batch.message->request_id))) {
        return reject(Reason::kInvalidCandidate);
      }
      // 在写入选择槽之前检查容量。Busy 返回后，主动端仍可换编号重新申请。
      if (pool_.Full(index != 0 || req->force_new, req->prefer_port_mapping)) {
        return reject(Reason::kBusy);
      }
      // 第 0 轮无需对称锁。其他轮在消息处理回调里只能尝试立即获取，
      // 不能挂起等待。
      if (index) {
        auto lease = lock_.TryLock();
        if (!lease) {
          return reject(Reason::kBusy);
        }
        // 先把锁保存在 Connector，之后 Serve 会接管它，
        // 保护这轮监听和反向探测。
        reserved_ = std::move(lease);
        inbox_[index].method = decision.method;
      }
      // 通过全部检查才推进轮次，避免一次 Busy 让后续请求被误判为过期。
      current_ = index;
    }
  } else {
    // ...
  }
  // 轮次和资源检查通过后，由服务端处理该轮的请求与重传。
  return server_.Receive(signaling, inbox_[index], std::move(m));
}
```

双方通过应用的可信信令确认多轮支持后再配置 `supports_multi_round(peer)`。默认只尝试一轮对称路径。响应端检查轮序，额外轮还要求前一轮批次已有 `PunchCompleted` 且新请求号更大。池容量不足或锁不可用时，在占用选择槽前返回 Busy。新对称轮使用新 Socket，旧轮重复批次可按已有请求号找到原槽。

对照 [PredictedPaths](../../tests/m3.cc#L957) 和 [调用组合](../../tests/m3.cc#L1187-L1195) 检查方法、轮次和租约分支。这些是受控测试，无法据此推算公网成功率。

[上篇 010](010-peer_conn_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 012](012-signalling_codec_cn.md)
