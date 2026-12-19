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
  auto a = PeerConn::Create(config, executor);
  config.local_peer_id = bob;
  auto b = PeerConn::Create(config, executor);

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
  sender.on_connected = [&](const ConnectionInfo& info) {
    auto status = a->Send(info.remote_peer, {&value, 1}, [](base::Status sent) {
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
  if (link(*a, alice, *b, bob, std::move(sender)) &&
      link(*b, bob, *a, alice, std::move(receiver)) && a->Connect(bob).ok()) {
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
