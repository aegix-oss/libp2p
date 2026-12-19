#pragma once
#include "p2p/agent/agent.h"

namespace demo {

// The demo authenticates by construction: each callback is wired to one
// known peer. Replace this link with your application's signaling transport.
struct Peer {
  p2p::PeerId id;
  std::unique_ptr<p2p::Agent> agent;
  std::unique_ptr<p2p::TransportChannel> channel;
  std::shared_ptr<base::coro::Event> closed;
  base::coro::Event connected;
  base::coro::Event received;
  base::coro::Event failed;

  void Open(base::Executor& e, unsigned number, base::IpAddress ip);
  bool Start(Peer& other, base::IpAddress ip);
  bool Listen(std::byte expected);
  base::coro::Task<bool> Send();
};

}  // namespace demo
