#include "p2p/punch/punch_mapping.h"
#include "p2p/stun/stun.h"

namespace p2p {
base::coro::Task<std::optional<Address>> ResolveMapping(
    PunchContext& punch,
    const SharedUdpSocket::Ptr& io,
    unsigned round,
    bool prefer_mapping,
    std::optional<base::Timestamp>* expires) {
  if (expires) {
    expires->reset();
  }
  if (prefer_mapping && punch.mapping) {
    auto lease = punch.mapping(io->local());
    if (lease && lease->external.host().IsIPv4() &&
        ValidAddress(lease->external) &&
        lease->expires > base::Clock::Get()->Now()) {
      if (expires) {
        *expires = lease->expires;
      }
      co_return lease->external;
    }
  }

  // Fresh sockets may see different public addresses. Rotate preferred STUN
  // destinations across rounds, retaining all configured fallbacks.
  const unsigned offset = round > 1 ? round - 1 : 0;
  for (size_t i = 0; i < punch.servers.size() && punch.core.running(); ++i) {
    auto server = punch.servers[(i + offset) % punch.servers.size()];
    auto result = co_await Bind(io, server, ChangeRequest::None, server, 40);
    if (result.message && result.message->mapped &&
        result.message->mapped->host().IsIPv4() &&
        ValidAddress(*result.message->mapped)) {
      co_return result.message->mapped;
    }
  }
  co_return std::nullopt;
}
}  // namespace p2p
