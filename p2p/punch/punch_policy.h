#pragma once
#include "p2p/punch/punch_types.h"

namespace p2p {

class PunchPolicy {
 public:
  // Directional eligibility. None still permits a response or direct path.
  static PunchMethod Method(NatType local, NatType remote, bool symmetric);
  // The first argument always denotes the winning transaction initiator.
  static PunchDecision Select(PeerId initiator,
                              PunchCapabilities first,
                              PeerId responder,
                              PunchCapabilities second);
};

}  // namespace p2p
