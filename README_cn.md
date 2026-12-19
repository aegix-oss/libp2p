# libp2p

[English](README.md)

**libp2p** 是一个 C++20 静态库。在 [base](https://github.com/aegix-oss/base) 的 `Executor` 上，每个 [PeerConn](p2p/peer_conn.h) 对应一个远端参与者。应用负责组织多个参与者，并按认证身份分发信令。

## 基本功能

- 使用 IPv4 或 IPv6 本机地址建立 UDP 直连。局域网内可以直接连接，无需配置 STUN。
- 通过 STUN Binding 查询 UDP 端口的映射地址，检测 NAT 映射行为、过滤行为和端口分配趋势。可在后台更新检测结果，也可以[单独运行检测程序](examples/nat_detect/main.cc)。
- 根据双方 NAT 类型和支持的能力选择打洞主动方，支持 IPv4 普通打洞、反向探测、共享监听器和信令重传。
- 并发验证直连与打洞路径，处理双方同时发起连接、连接超时、主动取消和网络切换。
- 在同一 UDP Socket 上分发 STUN、打洞控制报文和业务数据。支持回调接收、批量发送和协程关闭。
- 提供可独立部署的 [STUN 服务端](docs/stun_server_cn.md)，支持单地址 Binding 和双 IP、双端口换源测试。

## 总体架构

![PeerConn 总体架构](docs/figures/architecture_cn.svg)

`PeerConn::Create(config, executor, remote)` 绑定一个远端，远端为空或与本地身份相同时返回空指针。每个实例独立持有一个 `Agent`，可选第四个参数用于共享外部 `NatCollector`。需要独立接管 `TransportChannel` 时可直接使用 `Agent`。

`PeerConn::Create()` 返回 `std::shared_ptr<PeerConn>`。回调需要访问自身时可捕获 `weak_ptr`，避免循环引用。退出前在所属执行器上直接使用 `co_await conn->async_stop()`。如果将停止任务保存在变量中，该任务即使已完成，也可能持续持有对象直到任务销毁。

## 连接建立与 NAT 穿透

![直连与打洞的协商、执行和确认](docs/figures/traversal_cn.svg)

[Agent](p2p/agent/agent.h) 负责建连。[TraversalTaskManager](p2p/agent/traversal_task_manager.cc) 在所属执行器上管理活动连接，每笔连接由一个 [TraversalTask](p2p/agent/traversal_task.h) 保存事务号、候选地址对、校验状态和截止时间。同一对端同时只允许一笔活动事务。两端同时调用 `Connect()` 时，按 PeerId 字节序确定事务发起方，应用仍可使用 `async_disconnect()` 取消建连。

[启动连接](examples/peer_conn/main.cc)时，双方通过 [PunchSignaling](p2p/signalling/signalling.cc) 交换直连候选、NAT 快照和执行能力，再按相同的输入顺序调用 [PunchPolicy](p2p/punch/punch_policy.cc)。事务发起方负责最终选路，打洞主动方负责向对端申请监听器。两者可以是不同节点。例如 A 发起连接，B 可以根据协商结果向 A 申请监听端口并请求反向探测。

[DirectConnector](p2p/direct/direct_connector.cc) 探测已授权的本机地址。[PunchClient](p2p/punch/punch_client.cc) 在另一个 UDP 端口上获取映射，向对端的监听器发出首包，随后请求对端反向发包。两个分支可以并发执行。每条路径的 [ConnectivityCheck](p2p/core/handshake.cc) 都要在同一来源地址上收到对端的探测和本端挑战值的正确回显。发起方通过 `Confirm` 和 `ConfirmAck` 确认一条路径，其他探测随事务结束。

每笔穿透事务中，直连分支和协商选出的打洞分支借用同一份 [Context](p2p/core/context.h)，共用套接字池和截止时间。穿透任务分别记录各候选对的校验进度，并负责最终选路。

### 支持的功能

| 功能 | 接口与行为 |
| --- | --- |
| 节点管理 | `PeerConn::Create`、`SetCallbacks`、`Start`、`async_stop` 均在所属执行器调用 |
| 发起与取消 | `Connect()` 返回受理状态。`async_disconnect()` 取消建连或关闭已连接通道 |
| 信令接入 | `signalling()` 提供 `SetFrameSender` 和 `ReceiveFrame`，也可用 `SetSender` 和 `Receive` 传递结构化消息 |
| 入站与地址授权 | `on_incoming` 决定是否接受连接，未设置时拒绝入站。`allow_candidate` 审核对端、目标地址和端口 |
| 连接结果 | `on_connected` 报告路径，`on_connect_failed` 报告建连失败，`on_disconnected` 报告本地关闭。`IsConnected()` 查询当前连接，`remote_peer()` 返回绑定的身份 |
| 业务数据 | `Send`、`SendBatch`、`async_send_batch` 向绑定的远端发送。发送完成前保持载荷有效。`on_receive` 中的视图只在回调内有效 |
| 可执行的连接方式 | `Direct` 支持 IPv4 和 IPv6。IPv4 打洞支持 `ConeToCone`、`SymToCone` 和 `EasySymToEasySym` |

应用负责信令传输、身份认证和业务数据加密。已有结构化接口由应用序列化。也可通过 `conn->signalling().SetFrameSender(...)` 和 `ReceiveFrame(...)` 使用内置字节编解码。接收时传入从认证通路取得的对端身份。会话令牌只用于关联信令和 UDP 报文。详见[PeerConn 接入](docs/analysis/013-peer_conn_cn.md)和[信令编解码与路由](docs/analysis/006-signalling_codec_cn.md)。

单侧对称优先使用实际观察到的对端地址。端口有明确趋势时可预测相邻端口，双侧预测需要双方都具备方向证据。未实现生日悖论算法，双侧严格随机映射可能无法直连。

每次连接由独立的 [PunchConnector](p2p/punch/punch_connector.cc) 协调主动和被动流程。同一 Agent 的对称尝试互斥，直连和普通打洞可以并行。三种方法的双方计算集中在 [algorithms](p2p/punch/algorithms)。

默认保留单轮对称尝试。只有应用通过可信信令确认双方支持多轮扩展后，才应让 `Config::supports_multi_round(peer)` 在两端返回 true。每次最多三轮，分别使用新 Socket，并共享总截止时间。`Config::lookup_port_mapping` 可返回应用为指定本地 UDP 地址维护的有效映射和单调时钟到期时间。没有有效租约就回退到 STUN。详见[三种打洞算法与多轮尝试](docs/analysis/009-punch_algorithms_cn.md)。

## 主动建连时序

![主动建连、业务收发与本地断开](docs/figures/connection-sequence_cn.svg)

`Connect()` 返回成功表示任务已受理。收到 `on_connected` 后即可发送，早到的业务包随后通过 `on_receive` 交付。建连中调用 `async_disconnect()` 会取消任务并触发 `on_connect_failed`。

## 共享 UDP 与数据通道架构

`async_disconnect()` 只关闭指定对端的本地通道。其他实例可继续通信。UDP 本地关闭不会自动通知远端。`async_stop()` 会等待所有通道和底层 Socket 关闭。

![两个对端共用一个 UDP Socket](docs/figures/shared-udp_cn.svg)

### 底层通道与所有权

[SharedUdpSocket](p2p/core/shared_udp_socket.h) 统一接收底层 UDP 报文。协议处理器按优先级检查报文，未消费的报文可继续交给其他处理器或匹配的业务通道。共享端口上，打洞处理器先核对事务号，再完整解码属于自己的报文。多个模块使用同一端口时，无需各自启动接收循环。

[SocketPool](p2p/socket_pool/socket_pool.h) 管理一次连接使用的端口。直连分支创建本地 Socket，普通打洞响应方可以借用 [PunchListenerPool](p2p/punch/punch_listener.cc) 缓存的监听器。通道交付后，[TransportChannel](p2p/core/transport_channel.h) 继续持有实际通过验证的 Socket，由 `PeerConn` 持有并管理。直接使用底层 `Agent` 的调用者可在停止 Agent 后继续使用已接管的通道。

### 直接使用 TransportChannel

| 功能 | 接口与行为 |
| --- | --- |
| 通道信息 | `id()`、`local_address()` 和 `remote_address()` 返回通道编号、本地绑定地址和验证后的对端地址 |
| 接收 | `StartReceive` 订阅批量报文，`StopReceive` 停止订阅。报文只在回调期间有效，需要跨回调保留时再复制 |
| 发送 | `SendBatch` 使用完成回调，`async_send_batch` 可在协程中等待。发送缓冲区必须保留到操作完成 |
| 早到报文 | 从预留路由到首次订阅期间，默认每通道最多暂存 64 包、64 KiB，所有通道合计最多 4096 包、4 MiB |
| 关闭 | 先等待 `Agent::async_stop()`，再对所有通道执行 `async_close()`，最后统一等待 `socket_closed`。多个通道可能共用同一个关闭事件 |

## STUN 与 NAT 检测

[StunServer](p2p/stun/stun_server.h) 为节点提供映射地址观测。[PunchServer](p2p/punch/punch_server.h) 是 Agent 内置的打洞响应模块，按需创建或复用监听器并发送反向探测，无需单独部署。独立运行 STUN 服务不需要启动 Agent。

在 `Config::local_ips` 中指定一到两个不同的具体本机地址。启用普通打洞时，提供本机 IPv4 地址和一到五个解析好的 IPv4 STUN 地址，填入 `stun_servers`。后台 [NatCollector](p2p/nat/nat_collector.cc) 使用临时端口采样。打洞时仍需在实际发包端口上查询映射，临时端口取得的映射不能直接用作业务通道地址。

- `GetNatInfo()` 立即返回最近的快照。`Unknown` 表示证据不足，仍可尝试直连。
- `DetectNat()` 请求刷新。结果为 Unknown 或对称 NAT 缺少补测时，后台通常在 10 秒后重试，完整结果的刷新间隔为 600 秒。
- 网络切换时调用 `NotifyNetworkChanged()`。旧快照失效，未完成的连接结束，已交付的通道由应用管理。网络代次的获取方式见[网络监控示例](examples/m1_network.cc)。

## 在自己的程序中使用

将本仓库放在名为 `libp2p/` 的子目录中，与应用的 `CMakeLists.txt` 和 `main.cc` 并列。链接 `P2P::p2p` 会自动引入连接所需的库和头文件路径。只使用部分功能时，可以直接链接对应的模块。

| 目的 | CMake 目标 | 头文件 |
| --- | --- | --- |
| 建立 P2P 连接 | `P2P::p2p` | [peer_conn.h](p2p/peer_conn.h) |
| 独立接管通道 | `P2P::agent` | [agent.h](p2p/agent/agent.h) |
| 查询 NAT 类型 | `P2P::nat` | [nat_detector.h](p2p/nat/nat_detector.h) |
| STUN 客户端或服务端 | `P2P::stun` | [stun.h](p2p/stun/stun.h)、[stun_server.h](p2p/stun/stun_server.h) |
| 直接使用共享 UDP 和通道 | `P2P::core` | [shared_udp_socket.h](p2p/core/shared_udp_socket.h)、[transport_channel.h](p2p/core/transport_channel.h) |

下面的程序在回环地址上创建两个节点。A 在连接成功后发送一个字节，B 收到 42 后打印成功信息。信令帧在进程内传递。

**CMakeLists.txt**

```cmake
cmake_minimum_required(VERSION 3.24)
project(my_app LANGUAGES CXX)

set(P2P_BUILD_EXAMPLES OFF CACHE BOOL "")
set(BASE_ENABLE_COROUTINES ON CACHE BOOL "")
add_subdirectory(libp2p)

add_executable(my_app main.cc)
target_compile_features(my_app PRIVATE cxx_std_20)
target_link_libraries(my_app PRIVATE P2P::p2p)
```

**main.cc**

```cpp
#include <p2p/peer_conn.h>
#include <iostream>

using namespace p2p;
namespace coro = base::coro;

coro::Task<void> Run(base::Executor& executor, int& result) {
  base::IpAddress ip;
  ip.FromString("127.0.0.1");
  PeerId alice{}, bob{};
  alice.bytes[0] = std::byte{1};
  bob.bytes[0] = std::byte{2};
  Config config;
  config.local_ips = {ip};
  config.local_peer_id = alice;
  auto a = PeerConn::Create(config, executor, bob);
  config.local_peer_id = bob;
  auto b = PeerConn::Create(config, executor, alice);

  // In production, obtain the sender identity from the authenticated transport.
  auto link = [ip](PeerConn& local, PeerId from, PeerConn& remote, PeerId to,
                   PeerConn::Callbacks callbacks) {
    local.signalling().SetFrameSender(
        [from, to, &remote](const PeerId& peer, SendId, SignalFrame frame) {
          return peer == to && remote.signalling().ReceiveFrame(from, frame);
        });
    callbacks.on_incoming = [to](PeerId peer) { return peer == to; };
    callbacks.allow_candidate = [to, ip](PeerId peer, Address address) {
      return peer == to && address.host() == ip;
    };
    local.SetCallbacks(std::move(callbacks));
    return local.Start().ok();
  };

  coro::Event received;
  const std::byte value{42};
  PeerConn::Callbacks sender, receiver;
  sender.on_connected = [&](const ConnectionInfo&) {
    auto status = a->Send({&value, 1}, [](base::Status sent) {
      if (!sent.ok()) {
        std::cerr << sent.ToString() << "\n";
      }
    });
    if (!status.ok()) {
      std::cerr << status.ToString() << "\n";
    }
  };
  receiver.on_receive = [&](PeerId peer, base::ReceiveBatch batch) {
    for (const auto& packet : batch.packets()) {
      if (peer == alice && packet.payload.size() == 1 &&
          packet.payload[0] == value && !received.triggered()) {
        std::cout << "B received 42 from A\n";
        received.trigger();
      }
    }
  };
  if (a && b && link(*a, alice, *b, bob, std::move(sender)) &&
      link(*b, bob, *a, alice, std::move(receiver)) && a->Connect().ok()) {
    co_await coro::anyOf(
        received.get(),
        executor.WaitFor(base::TimeDelta::FromMilliseconds(6000)));
    if (received.triggered()) {
      result = 0;
    }
  }
  co_await coro::allOf(a->async_stop(), b->async_stop());
  executor.Stop();
}

int main() {
  base::Executor executor;
  int result = 1;
  executor.Run([&] { return Run(executor, result); });
  return result;
}
```

在应用目录中构建并运行。

```powershell
cmake -S . -B build-app -DBUILD_TESTING=OFF
cmake --build build-app --config Debug --target my_app
.\build-app\Debug\my_app.exe
```

使用单配置生成器时运行 `./build-app/my_app`。成功输出为 `B received 42 from A`。只有 B 的接收回调确认字节内容才会打印这条消息，A 发送成功并不能证明对端收到。

### 接入实际网络

1. 将两个节点放到各自的进程，使用各自的 PeerId 和本机网卡地址。将 `enable_cone` 设为 `true`，在 `stun_servers` 中配置已解析的 IPv4 STUN 地址。
2. 将 `SetFrameSender` 接入应用信令。接收端用认证通路提供的身份调用 `signalling().ReceiveFrame(peer, frame)`。跨线程时通过 `Executor::Post` 投递。
3. 按应用的信任关系实现 `on_incoming` 和 `allow_candidate`。示例只允许已知对端与回环地址，跨主机时需要核对实际目标地址和端口。

退出时让执行器保持运行，直到后台任务、业务通道和底层 Socket 都完成清理。完整双向收发示例见 [p2p_punch/main.cc](examples/p2p_punch/main.cc)。

## 编译与运行

准备 CMake 3.24 或更高版本、Git，以及支持协程的 C++20 编译器。默认使用 `std::format`。如果标准库缺少该功能，可安装 fmt 并在配置时传入 `-DBASE_USE_FMT=ON`。

### Windows · PowerShell

安装 Visual Studio 2022 和 C++ 开发工作负载，在仓库根目录执行以下命令。

```powershell
cmake -S . -B build -DBUILD_TESTING=ON -DP2P_BUILD_EXAMPLES=ON -DBASE_ENABLE_COROUTINES=ON
cmake --build build --config Debug --parallel 6
ctest --test-dir build -C Debug --output-on-failure
.\build\examples\Debug\peer_conn_example.exe
.\build\examples\Debug\p2p_punch_example.exe --debug
```

第一条命令用于配置工程。日常增量编译执行第二条即可。已有的 `build` 目录会沿用原来的生成器和平台，切换生成器或平台时请使用新的构建目录。

### 单配置生成器 · Ninja 或 Make

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=ON -DP2P_BUILD_EXAMPLES=ON
cmake --build build --parallel
ctest --test-dir build --output-on-failure
./build/examples/peer_conn_example
./build/examples/p2p_punch_example --debug
```

`p2p_punch_example` 示例成功后会打印 `Both channels exchanged UDP data after Agent shutdown.`，说明两个 Agent 停止后，应用仍能通过已交付的通道双向收发。验证真实 NAT 穿透还需要不同网络中的两个节点和应用信令通路。

### 依赖与构建选项

- `BUILD_TESTING` 控制测试目标，`P2P_BUILD_EXAMPLES` 控制下方四个示例。请保持 `BASE_ENABLE_COROUTINES=ON`。
- 如果父工程已有启用协程的 `base::base` 或 `base` 目标，CMake 会直接复用。否则 [cmake/base.cmake](cmake/base.cmake) 会将 [aegix-oss/base](https://github.com/aegix-oss/base) 的固定版本 `cc62d53160c9054bf2d10074717e14a2291625e2` 下载到 `build/_deps/base`。首次配置时需要联网或提前准备本地依赖。
- 离线构建时指定相互匹配的 base 和 corral 源码目录。为保证 `<base/...>` 头文件路径有效，base 源码目录名应为 `base`。

```sh
cmake -S . -B build-offline -DFETCHCONTENT_SOURCE_DIR_BASE=/path/to/base -DFETCHCONTENT_SOURCE_DIR_BASE_CORRAL=/path/to/corral
```

## 参考示例

| 示例程序 | 适用场景 |
|---|---|
| [peer_conn_example](examples/peer_conn/main.cc) | 每个实例绑定一个远端参与者。 |
| [p2p_punch_example](examples/p2p_punch/main.cc) | 跟踪两个 Agent 如何传递进程内信令，并在 Agent 停止后继续双向收发。传入 `--debug` 可查看详细日志。 |
| [p2p_m1_network_example](examples/m1_network.cc) | 使用 `base::NetworkMonitor` 获取网络快照与网络代次。 |
| [nat_detect](examples/nat_detect/main.cc) | 查看映射、过滤行为和 NAT 类型。无参数时会访问示例预设的公网 STUN 服务，也可以指定服务地址。 |
| [stun_server](examples/stun_server/main.cc) | 启动本地 Binding 服务，或配置两个 IP 和两个端口验证换源行为。详见[部署说明](docs/stun_server_cn.md)。 |

```powershell
.\build\examples\Debug\p2p_punch_example.exe --debug
.\build\examples\Debug\p2p_m1_network_example.exe
.\build\examples\Debug\nat_detect.exe
.\build\examples\Debug\stun_server.exe --help
```

要在本机验证 STUN，可在可执行文件目录打开两个终端。第一个运行 `stun_server.exe 127.0.0.1 3478`，第二个运行 `nat_detect.exe 127.0.0.1:3478`。单个回环地址可以验证 Binding 请求和响应，无法据此判断真实 NAT 的行为。

## 延伸阅读

[公共头文件](p2p.h) · [测试用例](tests/) · [设计方案](docs/libp2p_design.md) · [实施计划](docs/libp2p_implementation_plan.md) · [接入说明](docs/m3_implementation.md) · [源码学习目录](docs/analysis/README.md)
