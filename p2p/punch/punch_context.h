#pragma once

#include <functional>
#include <utility>
#include <vector>

#include "p2p/core/context.h"
#include "p2p/signalling/signalling.h"
#include "p2p/socket_pool/socket_pool.h"

namespace p2p {

// Created by RunPunch after negotiation. A cached listener must never retain
// this context or its callbacks beyond the current traversal.
struct PunchContext {
  explicit PunchContext(
      Context& core,
      PunchSignaling& signaling,
      base::IpAddress ip,
      const std::vector<Address>& servers,
      MappingProvider mapping,
      NatType local_nat,
      NatType remote_nat,
      std::function<bool(SocketId, Candidate, Candidate, PunchMethod)> activate)
      : core(core),
        signaling(signaling),
        ip(ip),
        servers(servers),
        mapping(std::move(mapping)),
        local_nat(local_nat),
        remote_nat(remote_nat),
        activate(std::move(activate)) {}

  // Borrow the same sockets, deadline and probe operations as Direct.
  Context& core;

  // Task-owned RPC session bound to this peer, transaction and session token.
  PunchSignaling& signaling;

  // Local IPv4 address used to bind punch sockets and select listeners.
  base::IpAddress ip;

  // Borrow the configured STUN destinations. The list must outlive RunPunch.
  const std::vector<Address>& servers;

  // Optional lookup of an application-maintained mapping for the exact bound
  // endpoint. Missing or expired leases fall back to STUN.
  MappingProvider mapping;

  // Local NAT snapshot frozen for negotiation. Drives local port prediction.
  NatType local_nat;

  // Peer NAT type from the negotiated capabilities, used for remote targets.
  NatType remote_nat;

  // Register the socket, local candidate, remote candidate and actual method
  // with the task. Success permits probing, pending a connectivity check.
  std::function<bool(SocketId, Candidate, Candidate, PunchMethod)> activate;

  // All current punch methods require IPv4 and the shared peer policy.
  bool Allows(Address target) const {
    return target.host().IsIPv4() && core.allowed(target);
  }
};
}  // namespace p2p
