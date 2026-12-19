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
  if (!mapped.host().IsIPv4() || !mapped.port()) {
    return {};
  }
  int port = mapped.port();
  if (type == NatType::SymmetricEasyInc) {
    ++port;
  } else if (type == NatType::SymmetricEasyDec) {
    --port;
  } else {
    return {};
  }
  if (port < 1 || port > 65535) {
    return {};
  }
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
  auto next = Predict(local.address, own);
  auto target = Predict(remote.address, peer);
  if (!next || !target) {
    return {};
  }
  local = {local.pair_id, *next, CandidateType::Predicted};
  remote = {remote.pair_id, *target, CandidateType::Predicted};
  return ReverseRequest{
      Operation::SendPunchPacketBothEasySym,
      SendPunchPacketBothEasySym{1, next->host(), next->port(), 0}};
}
std::optional<Candidate> RunBothEasyServer(
    const SendPunchPacketBothEasySym& job,
    uint64_t pair) {
  if (job.udp_socket_count != 1 || !job.public_ip.IsIPv4() ||
      !job.dst_port_num || job.wait_time_ms != 0) {
    return {};
  }
  // This field is already predicted by the sender.
  return Candidate{pair, Address(job.public_ip, job.dst_port_num),
                   CandidateType::Predicted};
}
```

若 B 也可预测且为 EasyDec，映射为 52000，A 会同时算出本地 41001 和远端 51999。发给 B 的字段已经是 41001，再递增一次就会错过端口。65535 递增或 1 递减均失败。预测只产生候选，不能替代地址授权或双向验证。

### 3.2 哪些端口能使用应用映射

[punch_mapping.cc · L14–38](../../p2p/punch/punch_mapping.cc#L14-L38)

```cpp
  if (prefer_mapping && punch.mapping) {
    auto lease = punch.mapping(io->local());
    if (lease && lease->external.host().IsIPv4() &&
        ValidAddress(lease->external) &&
        lease->expires > base::Clock::Get()->Now()) {
      if (expires) {
        *expires = lease->expires;
      }
      co_return lease->external;
    }
  }

  // Fresh sockets may see different public addresses. Rotate preferred STUN
  // destinations across rounds, retaining all configured fallbacks.
  const unsigned offset = round > 1 ? round - 1 : 0;
  for (size_t i = 0; i < punch.servers.size() && punch.core.running(); ++i) {
    auto server = punch.servers[(i + offset) % punch.servers.size()];
    auto result = co_await Bind(io, server, ChangeRequest::None, server, 40);
    if (result.message && result.message->mapped &&
        result.message->mapped->host().IsIPv4() &&
        ValidAddress(*result.message->mapped)) {
      co_return result.message->mapped;
    }
  }
  co_return std::nullopt;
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

[punch_connector.cc · L111–149](../../p2p/punch/punch_connector.cc#L111-L149)

```cpp
  const bool symmetric = decision.method != PunchMethod::ConeToCone;
  if (symmetric && decision.cone_first) {
    auto remaining =
        (core.deadline - base::Clock::Get()->Now()).ToMilliseconds();
    if (remaining >= 300) {
      auto window = base::TimeDelta::FromMilliseconds(
          remaining > 2400 ? 800 : remaining / 3);
      co_await coro::anyOf(client_.Attempt(punch, rounds::Pair(0),
                                           PunchMethod::ConeToCone, false),
                           core.executor.WaitFor(window));
    }
  }
  unsigned last = symmetric ? (multi_ ? rounds::kCount - 1 : 1) : 0;
  for (unsigned i = symmetric ? 1 : 0; i <= last; ++i) {
    for (unsigned retry = 0;; ++retry) {
      SymPunchLock::Lease lease;
      if (symmetric) {
        lease = co_await lock_.Lock();
      }
      if (!core.running() || base::Clock::Get()->Now() >= core.deadline) {
        co_return Reason::kCancelled;
      }
      auto reason = co_await client_.Attempt(punch, rounds::Pair(i, retry),
                                             decision.method, i == last);
      lease.reset();
      if (reason == Reason::kNone) {
        break;
      }
      if (reason != Reason::kBusy || retry >= rounds::kRetries) {
        co_return reason;
      }
      auto delay = base::TimeDelta::FromMilliseconds(100 << retry);
      if (base::Clock::Get()->Now() + delay >= core.deadline) {
        co_return Reason::kTimeout;
      }
      co_await core.executor.WaitFor(delay);
    }
  }
  co_return Reason::kNone;
```

`cone_first` 只有在剩余至少 300 ms 时试探，窗口为剩余时间的三分之一，上限 800 ms。对称尝试获取 `SymPunchLock`，返回后先释放锁再决定是否退避。Busy 依次等待 100、200、400 ms，不能越过事务截止时间。

### 3.4 为什么后一轮不能随意提前

[punch_connector.cc · L29–54](../../p2p/punch/punch_connector.cc#L29-L54)

```cpp
    if (index > 1 && !multi_) {
      return reject(Reason::kUnsupported);
    }
    if (!inbox_[index].selection.message) {
      if (index < current_ || index > current_ + 1 ||
          (index > 1 &&
           (!inbox_[index - 1].batch.result ||
            !std::holds_alternative<PunchCompleted>(
                *inbox_[index - 1].batch.result) ||
            m.request_id <= inbox_[index - 1].batch.message->request_id))) {
        return reject(Reason::kInvalidCandidate);
      }
      // Reject before consuming the slot. A new request may retry after Busy.
      if (pool_.Full(index != 0 || req->force_new, req->prefer_port_mapping)) {
        return reject(Reason::kBusy);
      }
      if (index) {
        auto lease = lock_.TryLock();
        if (!lease) {
          return reject(Reason::kBusy);
        }
        reserved_ = std::move(lease);
        inbox_[index].method = decision.method;
      }
      current_ = index;
    }
```

双方通过应用的可信信令确认多轮支持后再配置 `supports_multi_round(peer)`。默认只尝试一轮对称路径。响应端检查轮序，额外轮还要求前一轮批次已有 `PunchCompleted` 且新请求号更大。池容量不足或锁不可用时，在占用选择槽前返回 Busy。新对称轮使用新 Socket，旧轮重复批次可按已有请求号找到原槽。

对照 [PredictedPaths](../../tests/m3.cc#L957) 和 [调用组合](../../tests/m3.cc#L1187-L1195) 检查方法、轮次和租约分支。这些是受控测试，无法据此推算公网成功率。

[上篇 010](010-peer_conn_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 012](012-signalling_codec_cn.md)
