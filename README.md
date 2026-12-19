# libp2p

[简体中文](README_cn.md)

**libp2p** is a C++20 static library. Create one [PeerConn](p2p/peer_conn.h) per remote participant on a [base](https://github.com/aegix-oss/base) `Executor`. Your application owns the participant list and routes signaling by authenticated identity.

## Features

- Connect directly over IPv4 or IPv6. Peers on a LAN can use host addresses without configuring STUN.
- Use STUN Binding to observe a UDP port's mapped address. Discover NAT mapping, filtering and port allocation behavior in the background or with the [standalone detector](examples/nat_detect/main.cc).
- Choose which peer starts punching from both peers' NAT types and capabilities. IPv4 cone traversal supports reverse probes, listener reuse and signaling retries.
- Validate direct and punched paths concurrently. Handle simultaneous connection attempts, deadlines, cancellation and network changes.
- Share a UDP socket across STUN, traversal and application data. Receive via callbacks, send batches and close asynchronously.
- Run the [standalone STUN server](docs/stun_server.md) for single-address Binding or change requests with two IP addresses and two ports.

## Architecture

![PeerConn architecture](docs/figures/architecture.svg)

`PeerConn::Create(config, executor, remote)` binds a single remote peer. An empty or local remote ID returns null. Each instance owns an `Agent`. Pass a shared external `NatCollector` as the optional fourth argument. Use `Agent` directly to own a `TransportChannel`.

`PeerConn::Create()` returns `std::shared_ptr<PeerConn>`. Capture a `weak_ptr` when a callback needs to access its own connection to avoid cycles. Use `co_await conn->async_stop()` on the owning executor before exit. If you store the stop task in a variable, the completed task can retain the connection until the task is destroyed.

## Connection setup and NAT traversal

![Negotiation, direct probes and hole punching](docs/figures/traversal.svg)

[Agent](p2p/agent/agent.h) manages traversal. [TraversalTaskManager](p2p/agent/traversal_task_manager.cc) manages connections on its executor. Each [TraversalTask](p2p/agent/traversal_task.h) owns the transaction IDs, candidate pairs, validation state and deadline for one connection. Only one transaction can be active per remote peer. If both peers call `Connect()`, they compare peer IDs in byte order to choose the transaction initiator. Either application can cancel with `async_disconnect()`.

At [connection setup](examples/peer_conn/main.cc), [PunchSignaling](p2p/signalling/signalling.cc) exchanges direct candidates, NAT snapshots and capabilities. Both peers evaluate [PunchPolicy](p2p/punch/punch_policy.cc) with the same ordered inputs. The transaction initiator confirms the final route. The active punching peer requests a listener. For example, A may call `Connect()` while B requests a listener and reverse probes from A.

[DirectConnector](p2p/direct/direct_connector.cc) probes authorized host addresses. In parallel, [PunchClient](p2p/punch/punch_client.cc) can obtain a mapping on a separate UDP port, send the first probe to the remote listener and request reverse probes. Each [ConnectivityCheck](p2p/core/handshake.cc) needs a peer probe and a correct echo of its own challenge from the same address. The initiator commits one path with `Confirm` and `ConfirmAck`. The remaining probes stop as the transaction ends.

During each traversal, direct probes and the negotiated punch role borrow one [Context](p2p/core/context.h). They share a socket pool and deadline. The traversal task tracks each candidate pair separately and selects the winning path.

### Supported facilities

| Feature | API and behavior |
| --- | --- |
| Lifecycle | Call `PeerConn::Create`, `SetCallbacks`, `Start` and `async_stop` on the owning executor. |
| Connections | `Connect()` reports admission status. `async_disconnect()` cancels an attempt or closes a channel. |
| Signaling | Use `signalling()` with `SetFrameSender` and `ReceiveFrame` for bytes or `SetSender` and `Receive` for structured messages. |
| Authorization | `on_incoming` admits inbound connections, which are rejected by default. `allow_candidate` checks the peer, destination address and port. |
| Results | `on_connected`, `on_connect_failed` and `on_disconnected` report local events. Use `IsConnected()` for state and `remote_peer()` for identity. |
| Data | Use `Send`, `SendBatch` or `async_send_batch` for the bound peer. Keep payloads alive until completion. Views in `on_receive` are borrowed for that callback only. |
| Available methods | `Direct` supports IPv4 and IPv6. IPv4 traversal supports `ConeToCone`, `SymToCone` and `EasySymToEasySym`. |

The application provides signaling transport, authentication and any required data encryption. Use `conn->signalling().SetFrameSender(...)` and `ReceiveFrame(...)` for the built-in frame codec or retain your own serialization with `SetSender` and `Receive`. Pass the peer identity from the authenticated transport. The session token only correlates signaling and UDP packets.

Single-sided symmetric traversal can learn the observed endpoint. Directional mappings support one adjacent-port prediction. Dual prediction requires evidence on both sides. Randomized birthday matching is excluded, and two strictly random mappings may fail to connect.

Each traversal owns a [PunchConnector](p2p/punch/punch_connector.cc). Symmetric attempts share one lock per agent. Direct and ordinary cone attempts run independently. Both roles use the same [per-method algorithms](p2p/punch/algorithms).

The default allows one symmetric round. Set `Config::supports_multi_round(peer)` to return true on both peers only after negotiating extension support over authenticated signalling. Up to three rounds use fresh sockets within the original deadline. An optional `Config::lookup_port_mapping` callback supplies an application-maintained UDP mapping for the exact bound address with a monotonic expiration time. Missing or expired mappings fall back to STUN.

## Outbound connection sequence

![Outbound connection, data and local disconnect](docs/figures/connection-sequence.svg)

A successful `Connect()` means the attempt was admitted. Send from `on_connected` if needed. Buffered packets arrive through `on_receive` afterwards. Cancelling an attempt with `async_disconnect()` triggers `on_connect_failed`.

## Shared UDP and channel architecture

`async_disconnect()` closes one local channel. Other instances keep running. Local UDP closure does not notify the remote peer. `async_stop()` drains all channels and sockets.

![Two peers sharing a UDP socket](docs/figures/shared-udp.svg)

### Low-level channel ownership

[SharedUdpSocket](p2p/core/shared_udp_socket.h) owns the receive loop. Protocol handlers inspect packets in priority order. Unconsumed packets can reach another handler or a matching channel. On a shared port, traversal handlers check the transaction ID before decoding their own packets. Several protocols can use one port without competing receive loops.

[SocketPool](p2p/socket_pool/socket_pool.h) tracks the ports used by a connection. Direct paths open local sockets. A responding peer can borrow a listener cached by [PunchListenerPool](p2p/punch/punch_listener.cc). After handoff, [TransportChannel](p2p/core/transport_channel.h) retains the socket that passed validation. PeerConn owns the channel. Applications that take ownership directly through the low-level Agent API can keep using the channel after stopping the agent.

### Using TransportChannel directly

| Feature | API and behavior |
| --- | --- |
| Channel identity | `id()`, `local_address()` and `remote_address()` return the channel ID, local binding and verified peer address. |
| Receive | `StartReceive` subscribes to batches and `StopReceive` ends the subscription. Received bytes are borrowed for the callback. Copy them only if needed later. |
| Send | `SendBatch` takes a completion callback. Coroutines can await `async_send_batch`. Keep the payload alive until completion. |
| Early packets | Between route reservation and the first subscription, the defaults are 64 packets and 64 KiB per channel, with aggregate limits of 4,096 packets and 4 MiB. |
| Shutdown | Await `Agent::async_stop()`, call `async_close()` on all channels, then await their `socket_closed` events. Several channels may share the same event. |

## STUN and NAT discovery

[StunServer](p2p/stun/stun_server.h) reports mapped addresses to clients. [PunchServer](p2p/punch/punch_server.h) runs inside the agent, opens or reuses listeners and sends reverse probes. Only the former needs a separate deployment if you host your own STUN service. A standalone STUN server can run without an agent.

Set `Config::local_ips` to one or two distinct, concrete local addresses. For cone traversal provide a local IPv4 address and one to five resolved IPv4 addresses in `stun_servers`. The background [NatCollector](p2p/nat/nat_collector.cc) samples a temporary socket. Traversal queries the mapping again on the actual sending socket because the observed port belongs to the socket that sent the Binding request.

- `GetNatInfo()` returns the current snapshot immediately. An `Unknown` result means the evidence was inconclusive. Direct paths can still be tested.
- `DetectNat()` requests a refresh. Unknown results and symmetric NAT results missing an extra observation normally retry after 10 seconds. Complete results refresh after 600 seconds.
- Call `NotifyNetworkChanged()` when the network changes. This invalidates old observations and ends pending connections. Delivered channels remain under application control. See the [network monitor example](examples/m1_network.cc) for network generations.

## Use libp2p in an application

Place this repository in a `libp2p/` subdirectory next to your application's `CMakeLists.txt` and `main.cc`. Linking `P2P::p2p` supplies the include paths and libraries for a complete connection. For individual features, link the corresponding module.

| Purpose | CMake target | Header |
| --- | --- | --- |
| Connect peers | `P2P::p2p` | [peer_conn.h](p2p/peer_conn.h) |
| Own channels directly | `P2P::agent` | [agent.h](p2p/agent/agent.h) |
| Discover NAT behavior | `P2P::nat` | [nat_detector.h](p2p/nat/nat_detector.h) |
| Run a STUN client or server | `P2P::stun` | [stun.h](p2p/stun/stun.h), [stun_server.h](p2p/stun/stun_server.h) |
| Use shared UDP and channels directly | `P2P::core` | [shared_udp_socket.h](p2p/core/shared_udp_socket.h), [transport_channel.h](p2p/core/transport_channel.h) |

The example creates two loopback nodes and relays signaling frames in memory. A sends one byte when connected. B prints a message after receiving 42.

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

Build and run from the application directory.

```powershell
cmake -S . -B build-app -DBUILD_TESTING=OFF
cmake --build build-app --config Debug --target my_app
.\build-app\Debug\my_app.exe
```

With a single-configuration generator run `./build-app/my_app`. The expected output is `B received 42 from A`. The message appears only after B checks the received byte. A successful local send alone cannot prove delivery.

### Connect across networks

1. Run each peer in its own process with a distinct peer ID and a local interface address. Set `enable_cone` to `true` and configure resolved IPv4 STUN addresses in `stun_servers`.
2. Connect `SetFrameSender` to your signaling transport. Call `signalling().ReceiveFrame(peer, frame)` with the authenticated sender identity on the receiving executor. Use `Executor::Post` across threads.
3. Implement `on_incoming` and `allow_candidate` using your application's trust policy. The demo only accepts the known peer and loopback address. Check the actual destination addresses and ports for remote connections.

Keep the executor running until background tasks, channels and underlying sockets have drained. See [p2p_punch/main.cc](examples/p2p_punch/main.cc) for a complete bidirectional exchange.

## Build and run

Use CMake 3.24 or newer, Git and a C++20 compiler with coroutine support. The default build needs `std::format`. With an installed fmt package, use `-DBASE_USE_FMT=ON` if your standard library lacks it.

### Windows · PowerShell

Run from the repository root with Visual Studio 2022 and the C++ workload installed.

```powershell
cmake -S . -B build -DBUILD_TESTING=ON -DP2P_BUILD_EXAMPLES=ON -DBASE_ENABLE_COROUTINES=ON
cmake --build build --config Debug --parallel 6
ctest --test-dir build -C Debug --output-on-failure
.\build\examples\Debug\peer_conn_example.exe
.\build\examples\Debug\p2p_punch_example.exe --debug
```

The first command configures the build. For subsequent builds, run the second command. Reuse the existing generator and platform in `build`, or choose a fresh directory when changing them.

### Single-configuration generators · Ninja or Make

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug -DBUILD_TESTING=ON -DP2P_BUILD_EXAMPLES=ON
cmake --build build --parallel
ctest --test-dir build --output-on-failure
./build/examples/peer_conn_example
./build/examples/p2p_punch_example --debug
```

`peer_conn_example` prints `B received 42 from A`. The low-level `p2p_punch_example` prints `Both channels exchanged UDP data after Agent shutdown.` Testing across NATs requires two network locations and application signaling.

### Dependencies and build options

- `BUILD_TESTING` enables CTest targets. `P2P_BUILD_EXAMPLES` builds the four programs below. Keep `BASE_ENABLE_COROUTINES=ON`.
- CMake reuses a parent project’s coroutine-enabled `base::base` or `base` target. Otherwise [cmake/base.cmake](cmake/base.cmake) fetches [aegix-oss/base](https://github.com/aegix-oss/base) at `cc62d53160c9054bf2d10074717e14a2291625e2` into `build/_deps/base`. The first configure needs network access unless dependencies are available locally.
- For an offline build, supply matching checkouts of base and corral. Keep the base directory named `base` so that `<base/...>` includes resolve.

```sh
cmake -S . -B build-offline -DFETCHCONTENT_SOURCE_DIR_BASE=/path/to/base -DFETCHCONTENT_SOURCE_DIR_BASE_CORRAL=/path/to/corral
```

## Reference demos

| Program | What to try |
|---|---|
| [peer_conn_example](examples/peer_conn/main.cc) | Bind each PeerConn to one remote participant. |
| [p2p_punch_example](examples/p2p_punch/main.cc) | Trace two agents, in-process signaling and UDP exchange after both agents stop. Use `--debug` for detailed logs. |
| [p2p_m1_network_example](examples/m1_network.cc) | Read a network snapshot and its generation through `base::NetworkMonitor`. |
| [nat_detect](examples/nat_detect/main.cc) | Inspect mapping, filtering and NAT classification. With no arguments it contacts the configured public STUN servers. You can also supply STUN hosts as arguments. |
| [stun_server](examples/stun_server/main.cc) | Run a local Binding service or configure two IPs and two ports for change requests. See the [deployment guide](docs/stun_server.md). |

```powershell
.\build\examples\Debug\p2p_punch_example.exe --debug
.\build\examples\Debug\p2p_m1_network_example.exe
.\build\examples\Debug\nat_detect.exe
.\build\examples\Debug\stun_server.exe --help
```

For a local STUN check, run `stun_server.exe 127.0.0.1 3478` in one terminal and `nat_detect.exe 127.0.0.1:3478` in another from the executable directory. A single loopback endpoint can verify Binding but cannot establish the behavior of a real NAT.

## Further reading

[Public header](p2p.h) · [Tests](tests/) · [Design](docs/libp2p_design.md) · [Implementation plan](docs/libp2p_implementation_plan.md) · [Integration notes and source walkthroughs](docs/m3_implementation.md)

The design, plan and source walkthroughs are in Chinese.
