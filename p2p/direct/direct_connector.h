#pragma once
#include "p2p/core/candidate.h"
#include "p2p/core/context.h"
#include "p2p/socket_pool/socket_pool.h"

namespace p2p {

// Host candidates do not depend on the NAT snapshot or a STUN response.
class DirectConnector {
 public:
  static void Gather(Context&,
                     const std::vector<base::IpAddress>&,
                     bool ipv6,
                     std::function<void(SocketId, Candidate)> add);

  static base::coro::Task<void> Probe(Context&, uint64_t pair_id);
};

}  // namespace p2p
