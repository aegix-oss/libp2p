# libp2p 源码学习目录

从 [000 打洞原理](000-stun_and_udp_hole_punching_cn.md) 开始。先追踪一份 UDP 数据报，再验证一对地址，最后看应用怎样同时管理多个对端。每篇开头标出第一次阅读的范围，末尾给出一道自测题。

**第一次读源码**，按下列编号从内向外读。遇到跨模块调用，先看当前函数需要的输入和返回值，下一篇再跟进新的模块。

**第二次跟断点**，先从 [Agent 示例](../../examples/p2p_punch/main.cc) 跟踪一次连接，再用 [PeerConn 示例](../../examples/peer_conn/main.cc) 观察应用怎样管理这条连接。

## 一、看懂一份 UDP 数据报

| 按顺序阅读 | 本篇要走通的流程 |
|---|---|
| [000 打洞原理](000-stun_and_udp_hole_punching_cn.md) | 从地址改写到双向放行 |
| [001 共享 UDP](001-shared_udp_socket_cn.md) | 从一个接收入口分发数据报 |
| [002 STUN Binding](002-stun_cn.md) | 从一份请求得到一个映射 |
| [003 NAT 检测](003-nat_detection_cn.md) | 从多次观测汇总 NatInfo |

## 二、准备端口，验证一条路径

| 按顺序阅读 | 本篇要走通的流程 |
|---|---|
| [004 候选配对与 Socket 管理](004-candidates_and_sockets_cn.md) | 把端口交给一笔事务管理 |
| [005 双向验证](005-punch_validator_cn.md) | 从 Probe 和 Ack 判断路径可达 |

## 三、先传消息，再决定由谁打洞

| 按顺序阅读 | 本篇要走通的流程 |
|---|---|
| [006 信令收发](006-signalling_codec_cn.md) | 把应答送回正确的等待者 |
| [007 角色协商](007-traversal_signaling_cn.md) | 从能力和候选得到 PunchDecision |

## 四、先直连，再打洞，最后并发选路

| 按顺序阅读 | 本篇要走通的流程 |
|---|---|
| [008 单路径直连](008-direct_connector_cn.md) | 不用 STUN 走通一条 Host 路径 |
| [009 打洞算法](009-punch_algorithms_cn.md) | 从映射地址推导反向探测目标 |
| [010 并发选路](010-punch_branches_cn.md) | 在多条候选路径中锁定一条 |

## 五、从一笔事务走到多对端应用

| 按顺序阅读 | 本篇要走通的流程 |
|---|---|
| [011 通道交付](011-traversal_lifecycle_cn.md) | 交付或回滚，随后排空资源 |
| [012 Agent 调度](012-agent_cn.md) | 把一次事务接到应用回调 |
| [013 PeerConn](013-peer_conn_cn.md) | 单个远端的连接、断开与重连 |

## 第二遍，跟踪一次真实调用

用 [Agent 双端示例](../../examples/p2p_punch/main.cc) 先走通直连。两端都在本机回环地址上运行，信令在进程内传递，业务数据走 UDP。构建与运行命令见 [M3 接入与验证](../m3_implementation.md)。

| 运行阶段 | 建议断点 | 重点观察 |
|---|---|---|
| 受理 | [Manager::Connect](../../p2p/agent/traversal_task_manager.cc#L145-L173) | 记下本地事务 ID，确认任务已经登记 |
| 收集 | [DirectConnector::Gather](../../p2p/direct/direct_connector.cc#L5-L22) | 记录实际绑定端口、SocketId 和 pair_id |
| 协商 | [Negotiate](../../p2p/agent/traversal_flow.cc#L96-L113) → [Deliver](../../p2p/signalling/signalling.cc#L157-L188) | 对照请求号和回复中的双方身份 |
| 探测 | [Execute](../../p2p/agent/traversal_flow.cc#L313-L334) → [HandleHandshakePacket](../../p2p/agent/traversal_task.cc#L110-L168) | 区分 Probe、Ack 和 verified |
| 确认 | [Confirm](../../p2p/agent/traversal_task.cc#L170-L197) → [Prepare](../../p2p/agent/traversal_task.cc#L304-L325) | 确认选中的路径和重传时保持不变的随机值 |
| 交付 | [Finish](../../p2p/agent/traversal_flow.cc#L397-L418) → [Publish](../../p2p/agent/traversal_flow.cc#L337-L376) | 看通道从 pending 移入回调结果 |
| 收发和关闭 | [Peer::Listen、Send 与 Run](../../examples/p2p_punch/main.cc#L53-L111) | 检查 Agent 释放后谁还持有底层端口 |

要看打洞分支，换到 [Case::Cone](../../tests/m3.cc#L337-L356)，从 [RunPunch](../../p2p/agent/traversal_flow.cc#L237-L254) 进入 [PunchClient::Attempt](../../p2p/punch/punch_client.cc#L9-L67)。后台 NAT 检测可以与连接并行，已有快照时直接读取，没有快照时也可以用 Unknown 协商。

最后回到 [PeerConn::Connected](../../p2p/peer_conn.cc#L136-L189)，比较应用直接接管通道和通过绑定的 PeerConn 收发时各自由谁负责关闭。
