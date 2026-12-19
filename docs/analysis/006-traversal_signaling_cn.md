# 006 从 NAT 快照到穿透角色协商

[上篇 005](005-punch_validator_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 007](007-punch_branches_cn.md)

A 发起连接，为什么可能由 B 请求监听器？沿一次 `NegotiateTraversal` 区分事务发起方、打洞主动方和最终确认方。

## 1. 模块框架

![信令分层](figures/006-traversal_signaling-architecture.svg)

[管理器](../../p2p/agent/traversal_task_manager.cc#L300-L418) 负责入站准入、重复请求和同时发起仲裁。[TraversalTask](../../p2p/agent/traversal_flow.cc) 绑定线上身份，交换候选与能力。[PunchPolicy](../../p2p/punch/punch_policy.cc) 使用两端输入计算同一决策。[信令层](012-signalling_codec_cn.md) 负责消息交付与请求等待。

## 2. 两种角色与两套编号

![反向打洞示例](figures/006-traversal_signaling.svg)

| 字段 | 用途 | 双方同时发起时 |
|---|---|---|
| `id` | 本地取消、回调、池发送校验 | 原值保留 |
| `wire` 和 `token` | 信令与 UDP 控制包关联 | 落选端接受胜方的值 |
| `initiator` | 发送协商请求，最终发送 Confirm | 双方仍可切换时，PeerId 字节序较小者保留发起角色 |
| `decision.active_peer` | 发起监听选择和反向请求 | 由双方 NAT、能力及策略计算 |

## 3. 从调用方进入源码

```mermaid
sequenceDiagram
  participant A as A · SendOffer
  participant M as B · Manager
  participant B as B · AnswerOffer
  A->>M: NegotiateTraversal
  M->>M: Select 检查历史、候选与授权
  M->>B: 启动或切换事务
  B->>B: Select 策略、匹配 Host、缓存应答
  B-->>A: TraversalNegotiated
  A->>A: 按 A、B 顺序重算并校验
```

### 3.1 为什么连接不等待后台采样

[traversal_flow.cc · L262–282](../../p2p/agent/traversal_flow.cc#L262-L282)

```cpp
  auto ip = std::find_if(services.config.local_ips.begin(),
                         services.config.local_ips.end(),
                         [](auto address) { return address.IsIPv4(); });
  NatType nat = NatType::Unknown;
  if (services.collector && ip != services.config.local_ips.end() &&
      services.collector->Compatible(services.executor, services.config.network,
                                     *ip)) {
    auto snapshot = services.collector->Snapshot();
    if (snapshot.mapped && snapshot.local.host() == *ip) {
      nat = snapshot.nat_type();
    }
    if (!snapshot.mapped) {
      services.collector->Refresh();
    }
  }
  const bool mapped = services.config.enable_cone &&
                      ip != services.config.local_ips.end() &&
                      !services.config.stun_servers.empty();
  capabilities = {nat, mapped, mapped && services.config.enable_single_sym,
                  mapped && services.config.enable_both_easy,
                  services.config.try_cone_before_sym};
```

[采集器](../../p2p/nat/nat_collector.cc) 独立运行。执行器、网络和 IPv4 匹配时读取一次快照，映射缺失就请求刷新。本次仍可带 `Unknown` 协商。`mapped` 表示具备映射探测条件，和是否已有 NAT 结果分开判断。多轮能力另由 `supports_multi_round(peer)` 在协商前确定，见 [011](011-punch_algorithms_cn.md)。

### 3.2 从决策表追到实际执行

[Method](../../p2p/punch/punch_policy.cc) 计算单向资格。下表是允许对称策略时的理论结果。C 表示普通打洞，S 表示单侧对称，E 表示双 EasySym。行是本端，列是对端。

| 本端 | Open | Cone | EasySym | Sym | Unknown |
|---|---|---|---|---|---|
| Open | — | — | — | — | — |
| Cone | — | C | — | — | C |
| EasySym | — | S | E | — | S |
| Sym | — | S | — | — | S |
| Unknown | C | C | — | — | C |

[punch_policy.cc · L38–68](../../p2p/punch/punch_policy.cc#L38-L68)

```cpp
PunchDecision PunchPolicy::Select(PeerId initiator,
                                  PunchCapabilities first,
                                  PeerId responder,
                                  PunchCapabilities second) {
  using enum PunchMethod;
  const bool cone = first.cone && second.cone;
  auto select = [&](bool symmetric) -> PunchDecision {
    auto forward = Method(first.nat, second.nat, symmetric);
    auto reverse = Method(second.nat, first.nat, symmetric);
    auto method = forward == None ? reverse : forward;
    if (method == None || (method == ConeToCone && !cone)) {
      return {};
    }
    PeerId active = forward == None ? responder : initiator;
    if (method == EasySymToEasySym && responder.bytes < initiator.bytes) {
      active = responder;
    }
    return {method, active,
            method != ConeToCone && cone && first.try_cone_before_sym &&
                second.try_cone_before_sym};
  };
  auto decision = select(true);
  // Re-evaluate with the disabled-symmetric rules at most once.
  if ((decision.method == SymToCone &&
       !(first.single_sym && second.single_sym)) ||
      (decision.method == EasySymToEasySym &&
       !(first.both_easy && second.both_easy))) {
    return select(false);
  }
  return decision;
}
```

先按发起方、响应方顺序算正反两个方向。正向无资格才采用反向，双 EasySym 另取 PeerId 较小的一端主动。专项能力不足时以 `symmetric=false` 重算一次。`cone_first` 还要求双方支持普通打洞且都愿意先试。

以 [ReverseCone](../../tests/m3.cc#L730) 对应的方向问题为例，设 A 为 Open，B 为 Unknown。A → B 无资格，B → A 在检查远端 Open 之前命中本端 Unknown 分支。双方都支持普通打洞时，B 请求 A 的监听器，最终仍由 A 发送 Confirm。再把 A、B 都换成 EasySym，若未同时开启双端专项能力，禁用对称策略后可能只剩直连。

### 3.3 为什么要检查整份应答

[traversal_flow.cc · L140–151](../../p2p/agent/traversal_flow.cc#L140-L151)

```cpp
  auto* reply = std::get_if<TraversalNegotiated>(&result);
  if (!reply || reply->capabilities.nat < NatType::Unknown ||
      reply->capabilities.nat > NatType::SymmetricEasyDec ||
      !AllowedCandidates(services.cb, peer, reply->listeners) ||
      (reply->listeners.empty() &&
       reply->decision.method == PunchMethod::None) ||
      reply->decision != PunchPolicy::Select(services.config.local_peer_id,
                                             capabilities, peer,
                                             reply->capabilities)) {
    Fail(Reason::kInvalidCandidate);
    co_return;
  }
```

[AllowedCandidates](../../p2p/agent/traversal_flow.cc#L62-L78) 允许至多两个不同的 Host 编号 1、3，逐项检查地址和应用授权。B 可以接受空 Host 列表，只要有可用打洞方法。B 如果没有任何匹配且方法为 None，就返回 `kUnsupported`。A 还会逐项核对本地编号、类型和地址族，全部通过后才启动各对校验。

`remote_nat` 提示只用于预测和对比。`direct_candidates` 在有效期内可以调整两个已有候选的优先级。两者都不能让未协商的地址直接进入探测。

### 3.4 两端同时 Connect 如何收敛

假设 A 的 PeerId 更小，两端都在等自己发出的协商请求。A 忽略 B 的竞争请求，容量允许时记录其线上 ID。B 通过入站授权后改为响应方，替换 `wire` 和 `token`，调用 `Interrupt` 唤醒旧等待。

[traversal_flow.cc · L96–113](../../p2p/agent/traversal_flow.cc#L96-L113)

```cpp
coro::Task<void> TraversalTask::Negotiate() {
  auto bind = [&] {
    signaling.Bind(services.config.local_peer_id, peer, wire, token,
                   [this](TraversalMessage message) {
                     services.signals.Send(std::move(message));
                   });
  };
  bind();
  if (initiator) {
    co_await SendOffer();
    if (initiator || !live()) {
      co_return;
    }
    // The peer won simultaneous open. Rebind before replying on its wire ID.
    bind();
  }
  AnswerOffer();
}
```

B 从 `SendOffer` 返回时会看到 `initiator` 已改变，重新绑定后才应答。已经协商完成的任务不会再次切换。对于同一请求的重传，`Select` 比较线上 ID、令牌和原始载荷，已有应答时重放，尚未完成时继续等原任务。

### 3.5 反向请求早于应答怎么办

[traversal_flow.cc · L80–92](../../p2p/agent/traversal_flow.cc#L80-L92)

```cpp
bool TraversalTask::Receive(SignalRoute route, TraversalMessage m) {
  if (!live() || m.transaction_id != wire || m.session_token != token) {
    return false;
  }
  if (route == SignalRoute::Response) {
    signaling.Deliver(std::move(m));
  } else if (route == SignalRoute::Request && negotiated &&
             decision.active_peer == peer &&
             decision.method != PunchMethod::None) {
    return connector.HandleMessage(signaling, decision, std::move(m));
  }
  return false;
}

```

若 B 主动申请监听器的消息先到 A，A 还没有 `negotiated`，就不会把请求交给 Connector。B 的 `async_request` 仍可按原编号重发。A 完成协商后还要确认主动方确为 B。对照 [Policy、ReverseCone、RequestBoundaries](../../tests/m3.cc) 区分策略选择、重传和参数校验。

[上篇 005](005-punch_validator_cn.md) · [M3 学习目录](../m3_implementation.md) · [下篇 007](007-punch_branches_cn.md)
