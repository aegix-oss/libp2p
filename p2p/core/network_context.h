#ifndef P2P_CORE_NETWORK_CONTEXT_H_
#define P2P_CORE_NETWORK_CONTEXT_H_
#include <optional>
#include "base/network/network_monitor.h"
#include "p2p/core/ids.h"

namespace p2p {
// Track one network monitor stream on its owner thread. The caller forwards
// snapshots to Update and retains ownership of the monitor.
class NetworkContext {
 public:
  // Return true for the first snapshot or a newer generation, even if the
  // network values match. Recheck caches using the new ID. An identical
  // generation returns false. Invalid, stale or conflicting snapshots fail.
  base::StatusOr<bool> Update(base::NetworkSnapshot snapshot);

  // Current local generation. Zero until the first successful update.
  NetworkId id() const { return id_; }

  // Borrow the last accepted snapshot or get nullptr before initialization.
  // Reacquire the pointer after an update.
  const base::NetworkSnapshot* snapshot() const {
    return snapshot_ ? &*snapshot_ : nullptr;
  }

 private:
  // Advances once per accepted generation and may differ from the monitor's
  // counter.
  NetworkId id_;
  // Last snapshot used to detect stale or conflicting updates.
  std::optional<base::NetworkSnapshot> snapshot_;
};

}  // namespace p2p
#endif
