#include <iostream>
#include <string_view>

#include "base/examples/console_logger.h"
#include "peer.h"

namespace demo {
using namespace p2p;
namespace coro = base::coro;

void Peer::Open(base::Executor& e, unsigned number, base::IpAddress ip) {
  id.bytes[0] = std::byte(number);
  Config c;
  c.local_peer_id = id;
  c.local_ips = {ip};
  agent = Agent::Create(c, e);
}

bool Peer::Start(Peer& other, base::IpAddress ip) {
  Callbacks cb;
  cb.send_traversal_message = [this, &other](const PeerId& to,
                                             TraversalMessage m) {
    if (to == other.id) {
      other.agent->HandleTraversalMessage(id, std::move(m));
    }
  };
  cb.on_incoming = [&other](
                       PeerId from,
                       const NegotiateTraversal&) -> std::optional<ChannelId> {
    if (from != other.id) {
      return {};
    }
    return ChannelId{};
  };
  cb.allow_candidate = [ip, &other](PeerId peer, Address a) {
    return peer == other.id && a.host() == ip;
  };
  cb.on_failed = [this](TransactionId, FailureReason reason) {
    std::cerr << "Connection failed (" << int(reason) << ")\n";
    failed.trigger();
  };
  cb.on_traversal_succeeded = [this](TraversalResult r) {
    std::cout << r.local_address.ToString() << " -> "
              << r.remote_address.ToString() << "\n";
    closed = std::move(r.socket_closed);
    channel = std::move(r.channel);
    connected.trigger();
  };
  agent->SetCallbacks(std::move(cb));
  return agent->Start().ok();
}

bool Peer::Listen(std::byte expected) {
  return channel
      ->StartReceive(
          [this, expected](base::ReceiveBatch b) {
            for (auto& d : b.packets()) {
              if (d.payload.size() == 1 && d.payload[0] == expected) {
                received.trigger();
              }
            }
          },
          [this](base::Status) { failed.trigger(); })
      .ok();
}

coro::Task<bool> Peer::Send() {
  // Descriptors and payload stay in the coroutine frame through completion.
  base::ConstBuffer buffer{id.bytes.data(), 1};
  base::Datagram d{{&buffer, 1}, channel->remote_address()};
  d.source_address = channel->local_address().host();
  auto result = co_await channel->async_send_batch({&d, 1});
  co_return result.status.ok();
}

coro::Task<void> Run(base::Executor& e, int& exit_code) {
  base::IpAddress ip;
  ip.FromString("127.0.0.1");
  Peer a, b;
  a.Open(e, 1, ip);
  b.Open(e, 2, ip);
  if (a.Start(b, ip) && b.Start(a, ip) && a.agent->Connect(b.id).ok()) {
    // Either peer can fail before its counterpart receives an offer.
    co_await coro::anyOf(coro::allOf(a.connected.get(), b.connected.get()),
                         a.failed.get(), b.failed.get());
  }
  co_await coro::allOf(a.agent->async_stop(), b.agent->async_stop());
  a.agent.reset();
  b.agent.reset();
  if (a.channel && b.channel && a.Listen(b.id.bytes[0]) &&
      b.Listen(a.id.bytes[0])) {
    auto [sent_a, sent_b] = co_await coro::allOf(a.Send(), b.Send());
    // Only the receipt events cross the callback boundary. The borrowed
    // datagrams are consumed synchronously in Listen().
    co_await coro::anyOf(coro::allOf(a.received.get(), b.received.get()),
                         a.failed.get(), b.failed.get(),
                         e.WaitFor(base::TimeDelta::FromMilliseconds(500)));
    if (sent_a && sent_b && a.received.triggered() && b.received.triggered() &&
        !a.failed.triggered() && !b.failed.triggered()) {
      std::cout << "Both channels exchanged UDP data after Agent shutdown.\n";
      exit_code = 0;
    }
  }
  for (auto* peer : {&a, &b}) {
    if (peer->channel) {
      co_await peer->channel->async_close();
      co_await *peer->closed;
    }
  }
  e.Stop();
}

}  // namespace demo

int main(int argc, char** argv) {
  // The application owns the sink. Install it before starting the executor.
  const bool debug = argc > 1 && std::string_view(argv[1]) == "--debug";
  base::examples::InstallConsoleLogger(debug ? base::LogLevel::Debug
                                             : base::LogLevel::Info);
  base::Executor e;
  int result = 1;
  e.Run([&] { return demo::Run(e, result); });
  return result;
}
