#pragma once
#include "p2p/nat/nat_types.h"
#include "p2p/stun/stun.h"

namespace p2p {

// Analyze mapped endpoints in allocation order against the local port.
// Requires at least three samples, or eight to infer Random. Performs no IO.
Allocation Analyze(uint16_t local, std::span<const Address>);

// Single-entry cache used on the socket owner thread.
class NatCache {
  // Copy of the most recently stored result.
  NatInfo info_;
  // Identify the original socket without keeping it alive across port reuse.
  std::weak_ptr<SharedUdpSocket> socket_;

 public:
  // Copy the result without extending the primary socket's lifetime.
  void Store(const SharedUdpSocket::Ptr& s, const NatInfo& n) {
    socket_ = s;
    info_ = n;
  }

  // Return a copy only for the same live socket and network generation. Use
  // base::Clock::Get()->Now() for now. The entry expires at detected_at + ttl.
  std::optional<NatInfo> Lookup(const SharedUdpSocket::Ptr& s,
                                NetworkId network,
                                base::Timestamp now,
                                base::TimeDelta ttl) const;
};

// Binding operation taking a target, CHANGE-REQUEST flags, and expected
// response source. Concurrent calls share one socket or a test network model.
using Probe =
    std::function<base::coro::Task<Reply>(Address, ChangeRequest, Address)>;

// Per-target evidence, including the initial reply if a later check fails.
struct StunProbeResult {
  // Primary server endpoint for the initial Binding request.
  Address target;
  // Initial response or failure, retained for diagnostics.
  Reply initial_binding;
  // Behavior and mapping measured for this target.
  NatInfo nat_info;
  // Validated response endpoints, including alternate sources.
  std::vector<Address> response_sources;
  // The primary mapping changed or could not be confirmed. Exclude it from
  // aggregation.
  bool unstable_binding = false;
  ProbeStatus change_both{};
  ProbeStatus change_port{};
  ProbeStatus filter_check{};
  ProbeStatus final_check{};
};

// Combined results for one primary socket, with optional secondary-socket
// evidence kept separate.
struct NatDetectionResult {
  // Aggregate classification across usable observations.
  NatInfo nat_info;
  // One entry per distinct target in input order, including timeouts.
  std::vector<StunProbeResult> probe_results;
  // Number of primary targets with a usable mapping.
  size_t valid_target_count = 0;
  // Unique response endpoints across valid observations, including alternates.
  size_t distinct_source_count = 0;
  // Public IPs differ, so a shared port trend would be unreliable.
  bool multiple_public_ips = false;
  // Different local endpoints prevent a combined classification.
  bool multiple_local_endpoints = false;
  // Last target tried on the extra socket. Empty if no attempt was made.
  std::optional<Address> extra_target;
  // Last extra binding result. Does not count toward the primary totals.
  Reply extra_binding;
  bool filtering_conflict = false;
};

// Probe resolved targets on one fresh IPv4 socket. Complete filtering tests
// before contacting alternate endpoints. Only the optional port trend check
// uses a second socket. initial_ms is the first wait per Binding transaction.
base::coro::Task<NatDetectionResult> DetectNatType(SharedUdpSocket::Ptr socket,
                                                   std::vector<Address> targets,
                                                   NetworkId network = {},
                                                   int initial_ms = 300);

// Probe one target with the supplied callback and return its summary.
base::coro::Task<NatInfo> Measure(Address, Probe, NetworkId);

// Probe primary targets with the supplied callback, without opening an
// extra socket.
base::coro::Task<NatDetectionResult> ProbeNatBehavior(std::vector<Address>,
                                                      Probe,
                                                      NetworkId);

// Recompute the summary using only primary probes on the given IP pair.
// Excludes extra-socket evidence and retains the original round timestamp.
NatDetectionResult SummarizeNatPath(const NatDetectionResult& round,
                                    base::IpAddress local,
                                    base::IpAddress external);

// Record a binding from another local port and refine the allocation trend if
// comparable. The primary mapping stays unchanged.
void ApplyExtra(NatDetectionResult&, const Reply&);

// Detect behavior through one server. A plain Binding server can supply a
// mapping even when the behavior remains unknown. Timing follows Bind.
base::coro::Task<NatInfo> DetectNatType(SharedUdpSocket::Ptr socket,
                                        Address target,
                                        NetworkId network = {},
                                        int initial_ms = 300);

}  // namespace p2p
