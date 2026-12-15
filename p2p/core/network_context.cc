#include "p2p/core/network_context.h"
#include <limits>
#include <utility>

namespace p2p {

base::StatusOr<bool> NetworkContext::Update(base::NetworkSnapshot snapshot) {
  if (snapshot.generation == 0) {
    return base::InvalidArgumentError("Network snapshot has no generation");
  }
  if (snapshot_) {
    // A monitor can advance its generation after recovering from a read
    // failure even when the interface list looks unchanged. Only compare
    // network contents when the generation itself is unchanged.
    if (snapshot.generation < snapshot_->generation) {
      return base::FailedPreconditionError("Stale network snapshot");
    }
    if (snapshot.generation == snapshot_->generation) {
      if (!snapshot.SameNetwork(*snapshot_)) {
        return base::InvalidArgumentError("Conflicting network generation");
      }
      return false;
    }
  }
  if (id_.value == std::numeric_limits<uint64_t>::max()) {
    return base::ResourceExhaustedError("NetworkId exhausted");
  }
  snapshot_ = std::move(snapshot);
  ++id_.value;
  return true;
}

}  // namespace p2p
