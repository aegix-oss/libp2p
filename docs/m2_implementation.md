# M2 共享 UDP、STUN 和 NAT 验收

按[源码学习目录](analysis/README.md)从 [000 打洞原理](analysis/000-stun_and_udp_hole_punching_cn.md) 和 [001 共享 UDP](analysis/001-shared_udp_socket_cn.md) 入手。先用 [002 STUN Binding](analysis/002-stun_cn.md) 理解一次映射观测，再跟着 [003 NAT 检测](analysis/003-nat_detection_cn.md) 从多次观测推导 NAT 类型。

## 检测当前设备

在工程根目录的 PowerShell 执行以下命令。无参数模式会向公网 STUN 服务发送少量 UDP Binding 请求。需要固定环境时可显式指定一个或多个可信的 IPv4 地址或域名，端口默认为 3478。

```powershell
cmake -S . -B build/m2 -G "Visual Studio 17 2022" -A x64
cmake --build build/m2 --config Release --parallel 6
.\build\m2\examples\Release\nat_detect.exe
.\build\m2\examples\Release\nat_detect.exe --easytier
.\build\m2\examples\Release\nat_detect.exe stun.miwifi.com stun.chat.bilibili.com stun.hitv.com
.\build\m2\examples\Release\nat_detect.exe stun.miwifi.com:3478
ctest --test-dir build/m2 -C Release --output-on-failure
.\build\m2\tests\Release\p2p_m2.exe 1000000
```

Linux 和 macOS 使用单配置构建。编译器与标准库需支持 C++20 和 std::format，也可按根目录说明接入 fmt。

```sh
cmake -S . -B build/m2 -DCMAKE_BUILD_TYPE=Release
cmake --build build/m2 --parallel 6
build/m2/examples/nat_detect
ctest --test-dir build/m2 --output-on-failure
build/m2/tests/p2p_m2 1000000
```

无参数时使用 examples/nat_detect/main.cc 的 kDefaultStunServers 固定列表，依次为 `211.159.178.231:8489`、`stun.225284.xyz:3478`、`47.115.208.211:11010`、`stun.miwifi.com:3478` 和 `stun.chat.bilibili.com:3478`。显式指定服务器会替换整份列表。公网映射由每次运行实测。

单独传入 `--easytier` 可使用原有的动态模式，参考 EasyTier 的 `connectivity/stun/collector.rs` 中的 sampled_servers。启用 `txt:stun.easytier.cn`、`stun.miwifi.com`，并从 `stun.chat.bilibili.com` 与 `stun.hitv.com` 随机选择一个。TXT 在启动 Executor 前通过系统 DNS 读取，最多取 16 个条目。所有模式均为每个域名随机选一个 IPv4 地址，按 IP 和端口去重。拿到有效映射返回 0，全部失败返回 1。

## 多服务联合检测

所有主目标并发复用同一个 UDP Socket，逐行显示实际本地地址和公网映射。Valid targets 统计有效主目标，distinct response endpoints 还包括经校验的备用响应地址。若只有一个有效响应源，类型保持 Unknown。一个支持 RFC 5780 的服务可以提供多个响应源。

1. 先做普通 Binding。提供 OTHER-ADDRESS 且备用地址未被其他主探测触及时，向主地址请求换 IP 和端口响应，超时再请求只换端口响应。普通服务仅贡献映射样本，不能仅凭不支持换源推断 APDF。
2. 全部过滤测试结束后再访问备用端点，最后复查初始映射。映射失效的样本不参加汇总。不同目标映射不同可判为 Symmetric；若证据不足以区分 ADM、APDM，保留 mapping=Unknown。若本地出接口地址不同，放弃联合分类。
3. 发现目标依赖且至少两个主目标有效时，另开本地临时端口补测。额外响应不计入主样本。只在同一公网 IP、主样本端口跨度为 1–15、额外端口超出原范围 1–99 时采纳弱方向提示。单次方向提示的 stride=0 表示步长未知，allocation_confidence 是启发式分值。多个公网 IP 时禁止跨出口推断端口趋势。

输出中的 local 是内核观测到的本地端点，mapped 是该服务观测到的外部映射。mapping 的 EIM、ADM、APDM 依次表示映射与目标无关、依赖目标地址、依赖目标地址和端口。filtering 的 EIF、ADF、APDF 是对应的入站过滤行为。APDM + APDF 对应本次观测的 Symmetric。出口、目的地址及网络设备策略都可能改变结果。普通 Binding 返回映射但缺少 OTHER-ADDRESS 时保留 Unknown，超时也不能直接推断 UDP 被封锁。

## 自建测试服务

在两个终端分别运行服务端和客户端。单地址模式用于验证普通 Binding。按 Ctrl+C 退出服务端。

```powershell
.\build\m2\examples\Release\stun_server.exe 127.0.0.1 3478
.\build\m2\examples\Release\nat_detect.exe 127.0.0.1:3478
```

Linux 回环通常支持 127/8，可验证四个端点和切换响应源的流程。服务端参数顺序为主 IP、主端口、备用 IP、备用端口。真实行为测试需要服务端实际持有两个可达地址，两个端口均可用。回环测试不会穿过实际网关。示例服务只用于受控测试环境，未实现公网运营所需的限流和认证。

```sh
build/m2/examples/stun_server 127.0.0.1 3478 127.0.0.2 3479
# 另一终端
build/m2/examples/nat_detect 127.0.0.1:3478
```

## 源码接入

业务代码用 `result.nat_info.nat_type()` 获取 `p2p::NatType` 枚举。它根据当前观测值计算，补测后再次调用即可获取更新后的分类。`Type()` 输出 EasyTier Rust 侧的枚举名，编号与 EasyTier 的 common.proto 一致。旧版枚举数值和文本若已保存，需要迁移后再读取。

| 旧名称 | 当前名称或判断方式 |
| --- | --- |
| RestrictedCone / PortRestrictedCone | Restricted / PortRestricted |
| EasyInc / EasyDec | SymmetricEasyInc / SymmetricEasyDec |
| Hard | Symmetric，随机分配另看 `allocation.kind == p2p::PortAllocation::Random` |

当映射和过滤都是 EndpointIndependent 时，比较本地与公网端点。地址和端口都相同为 OpenInternet，只有地址变化为 NoPat，端口也变化为 FullCone。SymUdpFirewall 保留 EasyTier 的枚举值，当前 UDP 检测器不会主动判为此类。

| 行为 | MappingBehavior（映射） | FilteringBehavior（过滤） |
| --- | --- | --- |
| EndpointIndependent | 换目标 IP 或端口仍使用同一个公网映射 | 任何来源都可向已有映射发包 |
| AddressDependent | 映射依赖目标 IP | 只接受联系过的 IP，来源端口不限 |
| AddressPortDependent | 映射依赖目标 IP 和端口 | 只接受联系过的 IP 与端口组合 |

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `mapping` | `p2p::MappingBehavior` | 向不同目的端点发包时，公网映射如何变化 |
| `filtering` | `p2p::FilteringBehavior` | 哪些外部源地址和端口可以向该映射回包 |
| `allocation.kind` | `p2p::PortAllocation` | 端口保留、递增、递减等分配特征 |

原先的 `Behavior` 已拆分，调用方应按字段改用对应枚举。若目标间的映射不同，但证据不足以区分 ADM 和 APDM，`mapping` 可以是 Unknown，同时 `nat_type()` 为 Symmetric。

检测时间 `detected_at` 使用 `base::Timestamp`，取自 `base::Clock::Get()->Now()`。缓存查询的当前时间和有效期分别使用 `base::Timestamp`、`base::TimeDelta`。到达有效期边界时缓存即失效。

```cpp
auto sample = monitor->snapshot();
const p2p::NetworkId network{sample.ok() ? sample->generation : 0};
auto cached = cache.Lookup(socket, network, base::Clock::Get()->Now(),
                           base::TimeDelta::FromSeconds(10));
if (cached && cached->nat_type() == p2p::NatType::Symmetric) {
  // 业务可根据映射、过滤和端口样本选择策略。
}
```

```cmake
add_subdirectory(libp2p)
target_link_libraries(my_tool PRIVATE
  P2P::nat
)
```

依赖顺序为 nat → stun → core → base。示例见 examples/nat_detect/main.cc。联合检测使用 `auto result = co_await p2p::DetectNatType(socket, targets, network);`，targets 是解析后的 SocketAddress 向量。result.probe_results 保存各目标观测，result.nat_info.mapped 只代表首个有效目标的映射。单目标调用 `auto info = co_await p2p::DetectNatType(socket, target, network);`，传入单个 `p2p::Address` 时直接得到 `NatInfo`。查询 NatCache 时重新读取当前网络代次。缓存要求原 Socket 仍然存活、对象一致、代次非零且相同、TTL 未过期。采样失败时使用零值禁用复用，更换监控器时重置缓存。检测应使用未与备用端点通信的 Socket。

服务内所有 Socket 共用同一个 PendingBudget，在 Executor 所属线程创建和销毁。每个 SharedUdpSocket 只安装一次底层接收订阅。高优先级控制消费者先匹配，业务通道按已确认的本地和远端地址分发。使用通配绑定发业务包时显式指定数据报源地址。首次订阅前按通道和服务的字节数、包数限制保留早到包，达到上限丢弃新包。正常回调借用数据，发送缓冲保留到完成。关闭示例见 tests/m2.cc 的 Channels。

```cpp
// 在拥有 socket 的 Executor 协程中，local 与 peer 由上层确认。
auto opened = p2p::TransportChannel::Create(socket, local, peer);
if (!opened.ok()) co_return;
std::unique_ptr<p2p::TransportChannel> channel = std::move(*opened);
auto status = channel->StartReceive(
    [](base::ReceiveBatch packets) { /* 同步消费 packets */ },
    [](base::Status error) { /* 交给业务处理 */ });
if (status.ok()) {
  // 在此等待业务完成，或把 channel 移交给业务对象。
}
co_await channel->async_close();
```

停止 Executor 前先保存 `auto closed_event = socket->closed_event()`，释放所有通道、服务端和候选引用，再 `co_await *closed_event`。Agent 交付、打洞和路径授权留在 P6。

## 2026-12-15 多服务联合探测验收

| 平台 | Release CTest | 默认主目标有效数 | 主端口 | Mapping / Filtering | 类型 |
| --- | ---: | ---: | ---: | --- | --- |
| Windows x64 | 75/75 | 4/5 | 57050 | APDM / APDF | Symmetric |
| Linux x86_64 | 65/65 | 4/5 | 52966 | APDM / APDF | Symmetric |
| macOS arm64 | 64/64 | 4/5 | 59521 | Unknown / APDF | Symmetric |

记录的是各平台一次无参数运行。三端均有一个 TXT 目标超时，多个不同公网出口导致端口趋势保持 Unknown。macOS 在主目标间观测到映射差异，但没有完成细分 ADM 和 APDM 的备用端点测试。公网出口策略也会造成映射差异，不能据此推断网关的固定属性。

三端分别执行 p2p_m2 1000000。每端通过 10,000 轮本地三服务联合测试，每轮复用一个主 Socket 并验证一个不同端口的额外绑定。服务用真实 UDP 收发和受控映射值，验证重复目标去重和源端口一致性。每端另外完成 100 万次单目标回环 Binding，最终失败 0 次，含 1 次刻意触发的重传。公网仅用于功能验证。

## 2026-12-14 验收记录

三端 Release。Windows 使用本机 MSVC 19.44，Linux x86_64 使用 GCC 14.3 和静态 libstdc++，macOS arm64 使用 Apple Clang 16。Linux 主机现有 Clang 14 和 15 与 libstdc++ 14 编译 chrono 或 ranges 时不兼容。macOS 补充 getentropy 声明，Linux 补充独立协程头文件的 exception 依赖。

| 平台 | 全量 CTest | 串行 100 万次耗时 | 串行重传 | 4 个进程各 25 万次，最慢进程 | 总失败 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Windows | 75/75 | 25.40 s | 2 | 13.79 s | 0 |
| Linux | 65/65 | 5.66 s | 1 | 1.50 s | 0 |
| macOS | 64/64 | 17.58 s | 1 | 13.06 s | 0 |

压测使用真实回环 UDP 和本进程 STUN 服务，每 100 次关闭并重建客户端 Socket。计时覆盖事务与重建，每个进程故意用错误事务 ID 替代一次有效响应，因此至少有一次重传。并发组各进程都重传一次。共 600 万次，失败按最终未获正确映射计数。四进程各自串行，未测单 Socket 百万并发。测试属于短时压力验证，未覆盖数小时驻留、移动切网或跨运营商互通。

上述历史结果包含现已移除的安装测试。当前构建仍会独立编译 P2P 公开头文件。M2 用映射表和过滤模型执行生产检测流程，验证三种映射与三种过滤的组合、步长、失效、丢包与乱序。乱序用例在全量测试后加入，三端单独复跑 p2p_m2 均通过。Linux 额外运行四端点真实回环，得到 EIM、EIF、OpenInternet。三端单独使用 stun.miwifi.com 均得到 APDM、APDF、Symmetric。单台四端点服务不足以从不等步长推断随机分配，分析器至少需要八个样本才给出 Random 启发式标签。公网结果只代表测试时的网络路径。
