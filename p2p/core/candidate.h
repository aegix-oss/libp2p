#pragma once
#include <cstdint>

#include "p2p/core/address.h"

namespace p2p {

// Record how the address was obtained, independently of the selected method.
enum class CandidateType { Host, ServerReflexive, Predicted };

// The initiator assigns a unique pair ID per transaction. Local socket IDs
// never cross the wire.
struct Candidate {
  uint64_t pair_id{};
  Address address;
  CandidateType type = CandidateType::Host;
  bool operator==(const Candidate&) const = default;
};

}  // namespace p2p
