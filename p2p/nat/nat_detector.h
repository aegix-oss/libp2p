#pragma once
#include "base/clock.h"
#include "p2p/stun/stun.h"

namespace p2p {

// UDP path classification. Values follow EasyTier common.proto and names match
// its Rust variants.
enum class NatType {
  // Too few distinct response sources or insufficient behavior evidence.
  Unknown = 0,
  // The public and local endpoints match and any source can reply.
  OpenInternet = 1,
  // The public IP changes, the port is preserved, and any source can reply.
  NoPat = 2,
  // All destinations share a translated port that accepts any source.
  FullCone = 3,
  // A stable mapping accepts replies from contacted IPs on any port.
  Restricted = 4,
  // A stable mapping accepts only contacted IP and port pairs.
  PortRestricted = 5,
  // Mappings vary by destination without a clear port allocation direction.
  Symmetric = 6,
  // Reserved for EasyTier compatibility. The UDP detector does not infer this
  // value.
  SymUdpFirewall = 7,
  // Destination-dependent mappings show an increasing public port trend.
  SymmetricEasyInc = 8,
  // Destination-dependent mappings show a decreasing public port trend.
  SymmetricEasyDec = 9
};

// How the public endpoint of one UDP socket varies with the destination.
enum class MappingBehavior {
  // Insufficient evidence to identify the mapping rule.
  Unknown,
  // EIM: changing the destination IP or port leaves the mapping unchanged.
  EndpointIndependent,
  // ADM: different ports on one destination IP share a mapping.
  AddressDependent,
  // APDM: even a port change on the same remote IP can change the mapping.
  AddressPortDependent
};

// Which remote sources can send to an existing mapping.
enum class FilteringBehavior {
  // The alternate-source tests were unavailable or inconclusive.
  Unknown,
  // EIF: any source can send, even one the socket has never contacted.
  EndpointIndependent,
  // ADF: only previously contacted IPs can send, from any port.
  AddressDependent,
  // APDF: both the source IP and port must match a contacted endpoint.
  AddressPortDependent
};

// Evidence strength, not a probability. Corroboration requires distinct
// primary IPs that agree on the same socket.
enum class FilteringConfidence { None, SingleSource, Corroborated };

enum class ProbeStatus {
  Skipped,
  Success,
  Timeout,
  Error,
  MappingChanged,
  LocalChanged,
  MissingAlternate,
  InvalidAlternate,
  TargetOverlap
};

// Pattern observed across public ports allocated on the same public IP.
enum class PortAllocation {
  // Samples are insufficient, inconsistent, or span multiple public IPs.
  Unknown,
  // All observed public ports equal the local port.
  Preserving,
  // Ports increase by one, or an extra binding suggests an upward trend.
  Incremental,
  // Ports decrease by one, or an extra binding suggests a downward trend.
  Decremental,
  // The signed step is constant and its magnitude exceeds one.
  FixedStride,
  // Enough samples lack a constant step. This is a heuristic classification.
  Random
};

// Evidence for predicting subsequent public ports.
struct Allocation {
  // Observed pattern. Defaults to Unknown.
  PortAllocation kind{};
  // Signed difference between successive ports. Zero means no nonzero step was
  // established.
  int stride = 0;
  // Heuristic port prediction score in [0, 1], independent of traversal
  // success.
  double confidence = 0;
};

// Behavior observed on one socket and network generation. A usable mapping may
// exist even when the classification is unknown.
struct NatInfo {
  // How the outbound destination affects the mapped endpoint.
  MappingBehavior mapping = MappingBehavior::Unknown;
  // Which inbound sources the mapping accepts.
  FilteringBehavior filtering = FilteringBehavior::Unknown;
  // Endpoint seen by the first valid target. Other targets may see a different
  // mapping.
  std::optional<Address> mapped;
  // Local endpoint that received the binding response, valid when mapped is
  // set.
  Address local;
  // Public port pattern and the evidence supporting it.
  Allocation allocation;
  // Network generation at probe time. Zero prevents cache hits.
  NetworkId network{};

  // Monotonic start time of detection, used as the cache TTL origin.
  base::Timestamp detected_at = base::Timestamp::Zero();
  // Probes can establish destination dependence even when they cannot
  // distinguish ADM from APDM.
  bool destination_dependent = false;
  FilteringConfidence filtering_confidence = FilteringConfidence::None;

  // Compute the current classification, including any later ApplyExtra update.
  NatType nat_type() const;

  // Return the static Rust-style name of nat_type() for display.
  const char* Type() const;
};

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
