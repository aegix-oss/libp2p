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
  std::shared_ptr<PeerConn> conn;
  std::array<bool, 4> connected{};
  std::array<int, 4> received{};
  Address local;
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
    node.conn = PeerConn::Create(config, e);
    node.conn->signalling().SetFrameSender(
        [&](PeerId to, SendId, SignalFrame frame) {
          if (node.drop) {
            node.dropped = true;
            return true;
          }
          return nodes.at(Index(to) - 1)
              .conn->signalling()
              .ReceiveFrame(node.id, frame);
        });
    REQUIRE(!node.conn->Start().ok());
    PeerConn::Callbacks cb;
    cb.allow_candidate = [ip](PeerId, Address addr) {
      return addr.host() == ip;
    };
    cb.on_incoming = [](PeerId) { return true; };
    cb.on_connected = [&](const ConnectionInfo& info) {
      REQUIRE(node.conn->IsConnected(info.remote_peer));
      REQUIRE(info.connection_method == ConnectionMethod::ConeToCone);
      node.connected.at(Index(info.remote_peer)) = true;
      node.local = info.local_address;
    };
    cb.on_connect_failed = [&](PeerId peer, FailureReason reason) {
      REQUIRE(!node.conn->IsConnected(peer));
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
      REQUIRE(!node.conn->IsConnected(peer));
      REQUIRE(node.connected.at(Index(peer)));
      node.connected.at(Index(peer)) = false;
      ++node.disconnected;
    };
    node.conn->SetCallbacks(std::move(cb));
    REQUIRE(node.conn->Start().ok());
  }
  auto tick = [&] { return e.WaitFor(base::TimeDelta::FromMilliseconds(5)); };
  base::ConstBuffer payload{hub.id.bytes.data(), 1};
  REQUIRE(!hub.conn->Send(a.id, payload, [](base::Status) { REQUIRE(false); })
               .ok());
  // Hold the responder's first reply so both sides have admitted the task.
  hub.drop = true;
  REQUIRE(a.conn->Connect(hub.id).ok());
  REQUIRE(!a.conn->Connect(hub.id).ok());
  while (!hub.dropped) {
    co_await tick();
  }
  co_await hub.conn->async_disconnect(a.id);
  co_await a.conn->async_disconnect(hub.id);
  REQUIRE(hub.cancelled == 1 && a.cancelled == 1);
  hub.drop = false;

  REQUIRE(a.conn->Connect(hub.id).ok());
  while (!a.connected[1] || !hub.connected[2]) {
    co_await tick();
  }
  auto listener = hub.local;
  REQUIRE(b.conn->Connect(hub.id).ok());
  while (!b.connected[1] || !hub.connected[3]) {
    co_await tick();
  }
  REQUIRE(listener == hub.local && hub.conn->ConnectionCount() == 2);
  REQUIRE(!hub.conn->Connect(a.id).ok());
  std::array<base::ConstBuffer, 2> batch{payload, payload};
  auto sent = co_await hub.conn->async_send_batch(a.id, batch);
  REQUIRE(sent.status.ok());
  while (a.received[1] < 2) {
    co_await tick();
  }
  REQUIRE(b.received[1] == 0);
  auto delayed = hub.conn->async_send_batch(a.id, batch);
  co_await coro::allOf(hub.conn->async_disconnect(a.id),
                       hub.conn->async_disconnect(a.id));
  REQUIRE(hub.disconnected == 1 && hub.conn->ConnectionCount() == 1);
  REQUIRE(a.conn->IsConnected(hub.id));
  co_await a.conn->async_disconnect(hub.id);
  bool completed = false;
  REQUIRE(hub.conn
              ->SendBatch(b.id, batch,
                          [&](base::SendBatchResult result) {
                            REQUIRE(result.status.ok());
                            completed = true;
                          })
              .ok());
  while (!completed || b.received[1] < 2) {
    co_await tick();
  }
  REQUIRE(a.conn->Connect(hub.id).ok());
  while (!a.connected[1] || !hub.connected[2]) {
    co_await tick();
  }
  REQUIRE(hub.conn->ConnectionCount() == 2);
  // Starting an old coroutine must not send on the replacement channel.
  auto stale = co_await std::move(delayed);
  REQUIRE(!stale.status.ok());
  REQUIRE(a.conn->Connect(b.id).ok());
  REQUIRE(b.conn->Connect(a.id).ok());
  while (!a.connected[3] || !b.connected[2]) {
    co_await tick();
  }
  REQUIRE(a.conn->ConnectionCount() == 2 && b.conn->ConnectionCount() == 2);
  hub.drop = true;
  PeerId pending{};
  pending.bytes[0] = std::byte{4};
  REQUIRE(hub.conn->Connect(pending).ok());
  co_await coro::allOf(hub.conn->async_stop(), hub.conn->async_stop());
  REQUIRE(hub.cancelled == 2);
  REQUIRE(hub.conn->ConnectionCount() == 0 && hub.disconnected == 3);
  REQUIRE(!hub.conn->Connect(a.id).ok() && !hub.conn->Start().ok());
  REQUIRE(hub.conn->GetStatistics().active == 0);
  co_await coro::allOf(a.conn->async_stop(), b.conn->async_stop());
  // A stop task retains its owner even if the application releases its handle
  // before awaiting the task. Agent callbacks must not form an ownership cycle.
  Config config;
  config.local_peer_id = pending;
  config.local_ips = {ip};
  auto owner = PeerConn::Create(config, e);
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
