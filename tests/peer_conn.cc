#include "p2p.h"

#include <array>
#include <cstdlib>
#include <iostream>

namespace {
using namespace p2p;
namespace coro = base::coro;

#define REQUIRE(expr)                                             \
  do {                                                            \
    if (!(expr)) {                                                \
      std::cerr << __LINE__ << " failed: " << #expr << std::endl; \
      std::exit(1);                                               \
    }                                                             \
  } while (false)

struct Node {
  PeerId id{};
  // Only the caller knows which participants belong to this scenario.
  std::array<std::shared_ptr<PeerConn>, 5> peers;
  PeerConn& To(PeerId remote) {
    return *peers.at(std::to_integer<int>(remote.bytes[0]));
  }
  std::array<bool, 4> connected{};
  std::array<int, 4> received{};
  int cancelled = 0;
  int disconnected = 0;
  bool drop = false;
  bool dropped = false;
};

int Index(PeerId id) {
  return std::to_integer<int>(id.bytes[0]);
}

coro::Task<void> Run(base::Executor& e) {
  base::IpAddress ip;
  ip.FromString("127.0.0.1");
  auto opened =
      SharedUdpSocket::Open(e, {ip, 0}, {}, std::make_shared<PendingBudget>());
  REQUIRE(opened.ok());
  auto io = std::move(*opened);
  StunServer server;
  REQUIRE(server.Start({io}).ok());
  std::array<Node, 3> nodes;
  auto& hub = nodes[0];
  auto& a = nodes[1];
  auto& b = nodes[2];
  int number = 0;
  for (auto& node : nodes) {
    Config config;
    node.id.bytes[0] = std::byte(++number);
    config.local_peer_id = node.id;
    config.local_ips = {ip};
    config.enable_direct = false;
    config.stun_servers = {io->local()};
    REQUIRE(!PeerConn::Create(config, e, node.id));
    REQUIRE(!PeerConn::Create(config, e, PeerId{}));
    for (int i = 1; i <= (number == 1 ? 4 : 3); ++i) {
      PeerId remote{};
      remote.bytes[0] = std::byte(i);
      if (remote == node.id) {
        continue;
      }
      auto& conn = node.peers[i];
      conn = PeerConn::Create(config, e, remote);
      REQUIRE(conn && conn->remote_peer() == remote);
      REQUIRE(!conn->Connect().ok());
      conn->signalling().SetFrameSender(
          [&, remote](PeerId to, SendId, SignalFrame frame) {
            REQUIRE(to == remote);
            if (node.drop) {
              node.dropped = true;
              return true;
            }
            // A valid offer for the hub must not enter the hub's B connection.
            if (&node == &a && to == hub.id) {
              REQUIRE(!hub.To(b.id).signalling().ReceiveFrame(node.id, frame));
            }
            return nodes.at(Index(to) - 1)
                .To(node.id)
                .signalling()
                .ReceiveFrame(node.id, frame);
          });
      REQUIRE(!conn->Start().ok());
      PeerConn::Callbacks cb;
      cb.allow_candidate = [ip](PeerId, Address addr) {
        return addr.host() == ip;
      };
      cb.on_incoming = [remote](PeerId id) {
        REQUIRE(id == remote);
        return true;
      };
      cb.on_connected = [&](const ConnectionInfo& info) {
        REQUIRE(node.To(info.remote_peer).IsConnected());
        REQUIRE(info.connection_method == ConnectionMethod::ConeToCone);
        node.connected.at(Index(info.remote_peer)) = true;
      };
      cb.on_connect_failed = [&](PeerId peer, FailureReason reason) {
        REQUIRE(!node.To(peer).IsConnected());
        REQUIRE(reason == FailureReason::kCancelled ||
                reason == FailureReason::kStopped);
        ++node.cancelled;
      };
      cb.on_receive = [&](PeerId peer, base::ReceiveBatch batch) {
        REQUIRE(node.connected.at(Index(peer)));
        for (auto& packet : batch.packets()) {
          REQUIRE(packet.payload.size() == 1 &&
                  packet.payload[0] == peer.bytes[0]);
          ++node.received.at(Index(peer));
        }
      };
      cb.on_disconnected = [&](PeerId peer, DisconnectReason reason) {
        REQUIRE(reason == DisconnectReason::Local ||
                reason == DisconnectReason::Stopped);
        REQUIRE(!node.To(peer).IsConnected());
        REQUIRE(node.connected.at(Index(peer)));
        node.connected.at(Index(peer)) = false;
        ++node.disconnected;
      };
      conn->SetCallbacks(std::move(cb));
      REQUIRE(conn->Start().ok());
    }
  }
  auto tick = [&] { return e.WaitFor(base::TimeDelta::FromMilliseconds(5)); };
  base::ConstBuffer payload{hub.id.bytes.data(), 1};
  REQUIRE(
      !hub.To(a.id).Send(payload, [](base::Status) { REQUIRE(false); }).ok());
  // Hold the responder's first reply so both sides have admitted the task.
  hub.drop = true;
  REQUIRE(a.To(hub.id).Connect().ok());
  REQUIRE(!a.To(hub.id).Connect().ok());
  while (!hub.dropped) {
    co_await tick();
  }
  co_await hub.To(a.id).async_disconnect();
  co_await a.To(hub.id).async_disconnect();
  REQUIRE(hub.cancelled == 1 && a.cancelled == 1);
  hub.drop = false;

  REQUIRE(a.To(hub.id).Connect().ok());
  while (!a.connected[1] || !hub.connected[2]) {
    co_await tick();
  }

  REQUIRE(b.To(hub.id).Connect().ok());
  while (!b.connected[1] || !hub.connected[3]) {
    co_await tick();
  }
  REQUIRE(hub.To(a.id).IsConnected() && hub.To(b.id).IsConnected());
  REQUIRE(!hub.To(a.id).Connect().ok());
  std::array<base::ConstBuffer, 2> batch{payload, payload};
  auto sent = co_await hub.To(a.id).async_send_batch(batch);
  REQUIRE(sent.status.ok());
  while (a.received[1] < 2) {
    co_await tick();
  }
  REQUIRE(b.received[1] == 0);
  auto delayed = hub.To(a.id).async_send_batch(batch);
  co_await coro::allOf(hub.To(a.id).async_disconnect(),
                       hub.To(a.id).async_disconnect());
  REQUIRE(hub.disconnected == 1 && !hub.To(a.id).IsConnected() &&
          hub.To(b.id).IsConnected());
  REQUIRE(a.To(hub.id).IsConnected());
  co_await a.To(hub.id).async_disconnect();
  bool completed = false;
  REQUIRE(hub.To(b.id)
              .SendBatch(batch,
                         [&](base::SendBatchResult result) {
                           REQUIRE(result.status.ok());
                           completed = true;
                         })
              .ok());
  while (!completed || b.received[1] < 2) {
    co_await tick();
  }
  REQUIRE(a.To(hub.id).Connect().ok());
  while (!a.connected[1] || !hub.connected[2]) {
    co_await tick();
  }
  REQUIRE(hub.To(a.id).IsConnected() && hub.To(b.id).IsConnected());
  // Starting an old coroutine must not send on the replacement channel.
  auto stale = co_await std::move(delayed);
  REQUIRE(!stale.status.ok());
  REQUIRE(a.To(b.id).Connect().ok());
  REQUIRE(b.To(a.id).Connect().ok());
  while (!a.connected[3] || !b.connected[2]) {
    co_await tick();
  }
  REQUIRE(a.To(hub.id).IsConnected() && b.To(hub.id).IsConnected() &&
          a.To(b.id).IsConnected() && b.To(a.id).IsConnected());
  hub.drop = true;
  PeerId pending{};
  pending.bytes[0] = std::byte{4};
  REQUIRE(hub.To(pending).Connect().ok());
  co_await coro::allOf(hub.To(a.id).async_stop(), hub.To(a.id).async_stop());
  REQUIRE(hub.To(b.id).IsConnected());
  co_await coro::allOf(hub.To(b.id).async_stop(), hub.To(pending).async_stop());
  REQUIRE(hub.cancelled == 2);
  REQUIRE(!hub.To(a.id).IsConnected() && !hub.To(b.id).IsConnected() &&
          hub.disconnected == 3);
  REQUIRE(!hub.To(a.id).Connect().ok() && !hub.To(a.id).Start().ok());
  REQUIRE(hub.To(a.id).GetStatistics().active == 0);
  co_await coro::allOf(a.To(hub.id).async_stop(), b.To(hub.id).async_stop());
  co_await coro::allOf(a.To(b.id).async_stop(), b.To(a.id).async_stop());
  // A stop task retains its owner even if the application releases its handle
  // before awaiting the task. Agent callbacks must not form an ownership cycle.
  Config config;
  config.local_peer_id = pending;
  config.local_ips = {ip};
  auto owner = PeerConn::Create(config, e, a.id);
  PeerConn::Callbacks callbacks;
  callbacks.allow_candidate = [](PeerId, Address) { return false; };
  owner->SetCallbacks(std::move(callbacks));
  owner->signalling().SetFrameSender(
      [](PeerId, SendId, SignalFrame) { return false; });
  REQUIRE(owner->Start().ok());
  std::weak_ptr<PeerConn> observer = owner;
  {
    auto stop = owner->async_stop();
    owner.reset();
    REQUIRE(!observer.expired());
    co_await std::move(stop);
  }  // Release the task frame and its shared_ptr parameter.
  co_await tick();
  REQUIRE(observer.expired());
  server.Stop();
  auto closed = io->closed_event();
  io.reset();
  co_await *closed;
  e.Stop();
}
}  // namespace

int main() {
  base::Executor e;
  e.Run([&] { return Run(e); });
}
