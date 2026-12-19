#pragma once
#include "p2p/punch/punch_context.h"

namespace p2p {
// Resolve on the actual socket. A returned lease is owned by the application.
// STUN results use the listener's normal idle TTL.
base::coro::Task<std::optional<Address>> ResolveMapping(
    PunchContext&,
    const SharedUdpSocket::Ptr&,
    unsigned round,
    bool prefer_mapping,
    std::optional<base::Timestamp>* expires = nullptr);
}  // namespace p2p
