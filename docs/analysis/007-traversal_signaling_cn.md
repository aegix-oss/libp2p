# 007 从 NAT 快照到穿透角色协商

上篇 [006 信令收发](006-signalling_codec_cn.md) · [源码学习目录](README.md) · 下篇 [008 单路径直连](008-direct_connector_cn.md)

> **本篇先看什么**　先固定 A 发起、B 响应，使用两份 NAT 快照算出谁申请监听器。算通一次后再加入同时发起和反向请求早到。

A 发起连接，为什么可能由 B 请求监听器？沿一次 `NegotiateTraversal` 区分事务发起方、打洞主动方和最终确认方。

## 1. 事务发起方与打洞主动方

![信令分层](figures/007-traversal_signaling-architecture.svg)

[管理器](../../p2p/agent/traversal_task_manager.cc#L300-L418) 负责入站准入、重复请求和同时发起仲裁。[TraversalTask](../../p2p/agent/traversal_flow.cc) 绑定线上身份，交换候选与能力。[PunchPolicy](../../p2p/punch/punch_policy.cc) 使用两端输入计算同一决策。[信令层](006-signalling_codec_cn.md) 负责消息交付与请求等待。

### 1.1 A 发起连接，为什么由 B 申请监听器？

![反向打洞示例](figures/007-traversal_signaling.svg)

| 字段 | 用途 | 双方同时发起时 |
|---|---|---|
| `id` | 本地取消、回调、池发送校验 | 原值保留 |
| `wire` 和 `token` | 信令与 UDP 控制包关联 | 落选端接受胜方的值 |
| `initiator` | 发送协商请求，最终发送 Confirm | 双方仍可切换时，PeerId 字节序较小者保留发起角色 |
| `decision.active_peer` | 发起监听选择和反向请求 | 由双方 NAT、能力及策略计算 |

## 2. 从协商请求到双方选出主动端

[![从协商请求到双方决策一致](figures/007-flow.svg)](figures/007-flow.svg)

[查看大图](figures/007-flow.svg)

### 2.1 NAT 检测未完成时，用什么信息协商？

[traversal_flow.cc · L258–334](../../p2p/agent/traversal_flow.cc#L258-L334)

```cpp
coro::Task<void> TraversalTask::Execute(coro::TaskGroup& replies) {
  if (!Transition(StateName::Gathering)) {
    co_return;
  }
  // 映射分支使用第一个 IPv4 地址。即使没有 IPv4，
  // 仍可能通过 IPv6 直连。
  auto ip = std::find_if(services.config.local_ips.begin(),
                         services.config.local_ips.end(),
                         [](auto address) { return address.IsIPv4(); });
  // 没有可用快照时先以 Unknown 参与协商，不在这条连接上等待检测完成。
  NatType nat = NatType::Unknown;
  // 共享采集器必须属于同一执行器、网络代次和本地接口。
  if (services.collector && ip != services.config.local_ips.end() &&
      services.collector->Compatible(services.executor, services.config.network,
                                     *ip)) {
    auto snapshot = services.collector->Snapshot();
    // 检测端口是临时端口。这里只取 NAT 分类，打洞端口随后需要单独获取映射。
    if (snapshot.mapped && snapshot.local.host() == *ip) {
      nat = snapshot.nat_type();
    }
    // 请求后台刷新，不在此处挂起。本次协商仍沿用刚才读取的分类。
    if (!snapshot.mapped) {
      services.collector->Refresh();
    }
  }
  // mapped 表示有条件执行映射探测，即使快照为空也可能为真。
  const bool mapped = services.config.enable_cone &&
                      ip != services.config.local_ips.end() &&
                      !services.config.stun_servers.empty();
  // 把本地配置和实际可用条件合并。缺少映射条件时也不能宣告专项能力。
  capabilities = {nat, mapped, mapped && services.config.enable_single_sym,
                  mapped && services.config.enable_both_easy,
                  services.config.try_cone_before_sym};
  // ...
}
```

[采集器](../../p2p/nat/nat_collector.cc) 独立运行。执行器、网络和 IPv4 匹配时读取一次快照，映射缺失就请求刷新。本次仍可带 `Unknown` 协商。`mapped` 表示具备映射探测条件，和是否已有 NAT 结果分开判断。多轮能力另由 `supports_multi_round(peer)` 在协商前确定，见 [009](009-punch_algorithms_cn.md)。

### 2.2 PunchPolicy 如何比较正向和反向两种选择？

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
  // 两端都能执行普通打洞时，才允许选择它或把它作为对称打洞前的试探。
  const bool cone = first.cone && second.cone;
  auto select = [&](bool symmetric) -> PunchDecision {
    // 参数按事务角色排列。调换两端再算一次，因为方法选择有方向性。
    auto forward = Method(first.nat, second.nat, symmetric);
    auto reverse = Method(second.nat, first.nat, symmetric);
    // 优先采用正向结果。只有发起端没有可用方法时才检查反向结果。
    auto method = forward == None ? reverse : forward;
    if (method == None || (method == ConeToCone && !cone)) {
      return {};
    }
    // 反向结果意味着响应方负责申请监听器，最终确认权仍留在事务发起方。
    PeerId active = forward == None ? responder : initiator;
    // 双 EasySym 两端都能主动，统一按 PeerId 字节序打破平局。
    if (method == EasySymToEasySym && responder.bytes < initiator.bytes) {
      active = responder;
    }
    // 双方都同意，且当前选的是专项方法时，才把普通试探排到前面。
    return {method, active,
            method != ConeToCone && cone && first.try_cone_before_sym &&
                second.try_cone_before_sym};
  };
  // 先算允许对称策略的结果，再根据选中的方法核对双方能力。
  auto decision = select(true);
  // 只要一端缺少该项能力，就禁用对称策略重算一次，结果也可能是 None。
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

## 3. 发起方为什么要重新计算应答中的决策？

[traversal_flow.cc · L115–193](../../p2p/agent/traversal_flow.cc#L115-L193)

```cpp
coro::Task<void> TraversalTask::SendOffer() {
  // ...
  NegotiateTraversal offer;
  offer.capabilities = capabilities;
  for (auto& pair : candidate_pairs) {
    offer.candidates.push_back(pair.local);
  }
  // 在本事务的总期限内等待协商应答。
  auto result = co_await signaling.async_request(
      services.executor, Op::NegotiateTraversal, std::move(offer), deadline);
  // 等待期间若因同时发起而变成响应方，就不再处理原请求的结果。
  if (!initiator || !live()) {
    co_return;
  }
  if (auto error = std::get_if<TraversalError>(&result)) {
    Fail(error->reason);
    co_return;
  }
  // 此处已经处理过错误应答。成功路径只接受 TraversalNegotiated 载荷。
  auto* reply = std::get_if<TraversalNegotiated>(&result);
  if (!reply || reply->capabilities.nat < NatType::Unknown ||
      reply->capabilities.nat > NatType::SymmetricEasyDec ||
      // 逐项检查 Host 编号、地址与应用授权。空列表需要有打洞分支兜底。
      !AllowedCandidates(services.cb, peer, reply->listeners) ||
      (reply->listeners.empty() &&
       reply->decision.method == PunchMethod::None) ||
      // 按原来的发起方、响应方顺序重算。比较整份决策，包括主动端和试探开关。
      reply->decision != PunchPolicy::Select(services.config.local_peer_id,
                                             capabilities, peer,
                                             reply->capabilities)) {
    // 拒绝整份不一致的应答，避免先启用其中一部分候选再发现角色冲突。
    Fail(Reason::kInvalidCandidate);
    co_return;
  }
  remote_nat = reply->capabilities.nat;
  decision = reply->decision;
  // ...
  negotiated = true;
}
```

[AllowedCandidates](../../p2p/agent/traversal_flow.cc#L62-L78) 允许至多两个不同的 Host 编号 1、3，逐项检查地址和应用授权。B 可以接受空 Host 列表，只要有可用打洞方法。B 如果没有任何匹配且方法为 None，就返回 `kUnsupported`。A 还会逐项核对本地编号、类型和地址族，全部通过后才启动各对校验。

`remote_nat` 提示只用于预测和对比。`direct_candidates` 在有效期内可以调整两个已有候选的优先级。两者都不能让未协商的地址直接进入探测。

## 4. 两端同时调用 Connect 时的角色仲裁

假设 A 的 PeerId 更小，两端都在等自己发出的协商请求。A 忽略 B 的竞争请求，容量允许时记录其线上 ID。B 通过入站授权后改为响应方，替换 `wire` 和 `token`，调用 `Interrupt` 唤醒旧等待。

[traversal_flow.cc · L96–113](../../p2p/agent/traversal_flow.cc#L96-L113)

```cpp
coro::Task<void> TraversalTask::Negotiate() {
  // 绑定当前 wire 与 token。仲裁后它们可能变化，
  // 因此这里保留可再次调用的闭包。
  auto bind = [&] {
    signaling.Bind(services.config.local_peer_id, peer, wire, token,
                   [this](TraversalMessage message) {
                     services.signals.Send(std::move(message));
                   });
  };
  bind();
  // 发起方在这里等待协商结果。等待期间，管理器可能收到对端的竞争请求。
  if (initiator) {
    // 仍为发起方时 SendOffer 已处理结果。已取消或超时也不能继续应答。
    co_await SendOffer();
    if (initiator || !live()) {
      co_return;
    }
    // 走到这里说明本端改为响应方。重新绑定胜方的线上身份，
    // 本地取消 ID 保持不变。
    bind();
  }
  // 原本就是响应方和中途切换的任务共用这条同步应答路径。
  AnswerOffer();
}
```

B 从 `SendOffer` 返回时会看到 `initiator` 已改变，重新绑定后才应答。已经协商完成的任务不会再次切换。对于同一请求的重传，`Select` 比较线上 ID、令牌和原始载荷，已有应答时重放，尚未完成时继续等原任务。

## 5. 反向监听请求先于协商应答到达，怎么办？

[traversal_flow.cc · L80–92](../../p2p/agent/traversal_flow.cc#L80-L92)

```cpp
bool TraversalTask::Receive(SignalRoute route, TraversalMessage m) {
  // 管理器已按 Peer 找到任务。还要排除上一笔事务的迟到消息和过期任务。
  if (!live() || m.transaction_id != wire || m.session_token != token) {
    return false;
  }
  // 应答交给当前等待项核对请求号与载荷，不占用反向请求的收件槽。
  if (route == SignalRoute::Response) {
    signaling.Deliver(std::move(m));
  } else if (route == SignalRoute::Request && negotiated &&
             decision.active_peer == peer &&
             decision.method != PunchMethod::None) {
    // 只有协商完成且对端被选为主动端，才接受它发来的监听或批次请求。
    return connector.HandleMessage(signaling, decision, std::move(m));
  }
  // false 表示不增加重复请求计数，正常处理完一份应答也会走到这里。
  return false;
}

```

若 B 主动申请监听器的消息先到 A，A 还没有 `negotiated`，就不会把请求交给 Connector。B 的 `async_request` 仍可按原编号重发。A 完成协商后还要确认主动方确为 B。对照 [Policy、ReverseCone、RequestBoundaries](../../tests/m3.cc) 区分策略选择、重传和参数校验。

---

**读完自测**　B 主动打洞时，最后由谁发送 Confirm？

上篇 [006 信令收发](006-signalling_codec_cn.md) · [源码学习目录](README.md) · 下篇 [008 单路径直连](008-direct_connector_cn.md)
