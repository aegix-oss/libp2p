#include "p2p/direct/direct_connector.h"

namespace p2p {

void DirectConnector::Gather(Context& context,
                             const std::vector<base::IpAddress>& ips,
                             bool ipv6,
                             std::function<void(SocketId, Candidate)> add) {
  uint64_t pair_id = 1;
  for (auto ip : ips) {
    if (!ip.IsIPv4() && !ipv6) {
      continue;
    }
    auto socket = context.OpenSocket(ip);
    if (!socket.ok()) {
      continue;
    }
    add(*socket,
        {pair_id, context.pool.Find(*socket)->local(), CandidateType::Host});
    pair_id += 2;
  }
}

base::coro::Task<void> DirectConnector::Probe(Context& context,
                                              uint64_t pair_id) {
  while (context.running()) {
    co_await context.probe(pair_id);
    co_await context.executor.WaitFor(base::TimeDelta::FromMilliseconds(100));
  }
}

}  // namespace p2p
