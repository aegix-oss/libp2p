# 008 DirectConnector 如何走通一条直连路径

上篇 [007 角色协商](007-traversal_signaling_cn.md) · [源码学习目录](README.md) · 下篇 [009 打洞算法](009-punch_algorithms_cn.md)

> **本篇先看什么**　只给 A 和 B 各一个 IPv4 地址，关闭打洞。沿一个 Host 候选从收集走到双向验证，再看增加第二个地址后的变化。

让 A 和 B 各绑定一个 IPv4 地址，启用 `enable_direct`，关闭 `enable_cone`，不配置 STUN。A 只知道 B 的 PeerId。两端通过应用信令交换本地地址，然后用真实 UDP 检查这些地址能否互通。这个最小场景对应 [Case::Direct](../../tests/m3.cc#L337-L364)。

## 1. DirectConnector 负责哪两步？

[DirectConnector](../../p2p/direct/direct_connector.cc) 只有两个主要操作。`Gather` 为可用地址申请本地端口，`Probe` 用已协商的编号反复探测。两者之间的地址交换由 [TraversalTask](../../p2p/agent/traversal_flow.cc#L295-L318) 完成。

| 阶段 | A 手里的信息 | 下一步还缺什么 |
|---|---|---|
| 收集 | 本地 SocketId 和 Host 候选 1 | B 对应的地址 |
| 协商 | 本地端口、B 的地址、共同的 pair_id | 对端挑战和本端挑战的回显 |
| 验证 | 同一地址上的两份有效证据 | 确认选路并交付通道 |

## 2. 从交换本地地址到双向确认

```mermaid
sequenceDiagram
  participant A as A · 发起方
  participant B as B · 响应方
  A->>A: Gather 创建本地候选 1
  A->>B: 协商请求携带 A 的地址
  B->>B: 收集并匹配本地端口
  B-->>A: 应答携带 B 的地址和编号 1
  A->>B: Probe 携带挑战 X
  B-->>A: Ack 回显 X
  B->>A: Probe 携带挑战 Y
  A-->>B: Ack 回显 Y
  A->>B: Confirm 锁定路径
  B-->>A: ConfirmAck
```

图中只画了一种到达顺序。双方都可以先发 Probe。A 收到 Ack(X) 后只知道自己发出的挑战有了回显，还要收到 B 发来的有效 Probe(Y)。这两项状态由 [ConnectivityCheck](005-punch_validator_cn.md) 独立记录。

## 3. Gather 如何把本地地址变成 Host 候选？

[direct_connector.cc · L5–22](../../p2p/direct/direct_connector.cc#L5-L22)

```cpp
void DirectConnector::Gather(Context& context,
                             const std::vector<base::IpAddress>& ips,
                             bool ipv6,
                             std::function<void(SocketId, Candidate)> add) {
  // Host 候选使用奇数编号。打洞分支另用偶数，避免两者同时存在时重号。
  uint64_t pair_id = 1;
  for (auto ip : ips) {
    // IPv6 未启用时跳过相应地址，不消耗编号。
    if (!ip.IsIPv4() && !ipv6) {
      continue;
    }
    // OpenSocket 成功时已注册握手订阅。单个地址绑定失败仍可尝试下一个。
    auto socket = context.OpenSocket(ip);
    if (!socket.ok()) {
      continue;
    }
    // 回调保存本地 SocketId。对端看到的是实际绑定的地址和候选编号。
    add(*socket,
        {pair_id, context.pool.Find(*socket)->local(), CandidateType::Host});
    pair_id += 2;
  }
}
```

设 A 绑定 `192.168.1.10:51000`，B 绑定 `192.168.1.20:52000`。A 通告候选 1。B 的 [AnswerOffer](../../p2p/agent/traversal_flow.cc#L195-L235) 找到同地址族的 Host 后，沿用编号 1 并返回自己的地址。A 在 [SendOffer](../../p2p/agent/traversal_flow.cc#L159-L176) 中按编号找到本地记录，启动校验后才把它标为 `enabled`。

## 4. Probe 只有一个路径编号，如何找到对端？

[direct_connector.cc · L24–30](../../p2p/direct/direct_connector.cc#L24-L30)

```cpp
base::coro::Task<void> DirectConnector::Probe(Context& context,
                                              uint64_t pair_id) {
  // 事务仍有效且尚未锁定路径时，才开始下一次发送。
  while (context.running()) {
    // 回到任务按编号查找候选，发送目的地址由这对候选的校验器给出。
    co_await context.probe(pair_id);
    // 从本次发送结束起等待 100 ms。外层任务组可以提前取消这段等待。
    co_await context.executor.WaitFor(base::TimeDelta::FromMilliseconds(100));
  }
}
```

[traversal_task.cc · L269–274](../../p2p/agent/traversal_task.cc#L269-L274)

```cpp
coro::Task<void> TraversalTask::Probe(uint64_t pair_id) {
  // 即使两个端点的候选列表顺序不同，仍能用共同编号找到对应记录。
  auto* pair = FindPair(pair_id);
  if (pair && pair->enabled) {
    // 使用 Start 时生成的挑战。同一条路径重试时，迟到的有效回显仍能被识别。
    co_await Send(*pair, HandshakePacketType::Probe, pair->check.challenge());
  }
}
```

A 使用本地 Socket 向 `192.168.1.20:52000` 发送。B 从自己的 Socket 向 A 的来源地址回包。验证通过后，发起方的 `verified` 事件唤醒 [Execute](../../p2p/agent/traversal_flow.cc#L313-L334)，随后才进入确认。握手和业务数据复用同一个 UDP 端口。

## 5. 三个对照实验：禁用 IPv6、增加地址和单向通信

| 实验 | 在源码中观察什么 |
|---|---|
| 禁用 IPv6，地址列表中 IPv6 排在 IPv4 前 | 第一次循环直接跳过，IPv4 仍得到编号 1 |
| 两个地址都成功绑定 | 编号为 1 和 3。协商后仅为已匹配的候选启动 Probe |
| 只允许一个方向的 UDP 通过 | 双向证据不足，不能发布通道。对照 [OneWay](../../tests/m3.cc#L410-L414) |

直连失败时，双方通告的本地地址可能无法跨网络使用。下一篇保留相同的验证规则，改用映射或预测地址来构造候选。

---

**读完自测**　收到协商应答后，还缺哪两份 UDP 证据？

上篇 [007 角色协商](007-traversal_signaling_cn.md) · [源码学习目录](README.md) · 下篇 [009 打洞算法](009-punch_algorithms_cn.md)
