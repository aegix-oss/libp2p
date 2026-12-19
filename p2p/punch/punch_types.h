#pragma once
#include <functional>
#include "p2p/core/ids.h"
#include "p2p/nat/nat_types.h"

namespace p2p {

// An existing application-maintained mapping for this exact local socket.
struct PortMapping {
  Address external;
  base::Timestamp expires;
};
using MappingProvider =
    std::function<std::optional<PortMapping>(Address local)>;

// A method describes an attempt. Direct connectivity runs independently.
enum class PunchMethod { None, ConeToCone, SymToCone, EasySymToEasySym };

// Each peer advertises a snapshot of its NAT and supported methods. Both
// peers use the same ordered snapshots when choosing the active peer.
struct PunchCapabilities {
  NatType nat = NatType::Unknown;
  bool cone = false;                // Can run the ordinary cone procedure.
  bool single_sym = false;          // Supports one symmetric NAT in the pair.
  bool both_easy = false;           // Supports two predictable symmetric NATs.
  bool try_cone_before_sym = true;  // Prefer a cone attempt before prediction.
  bool operator==(const PunchCapabilities&) const = default;
};

// The active peer requests the listener. It may differ from the peer that
// initiated traversal. A decision never selects the final connection path.
struct PunchDecision {
  PunchMethod method = PunchMethod::None;
  PeerId active_peer;
  bool cone_first = false;
  bool operator==(const PunchDecision&) const = default;
};

}  // namespace p2p
