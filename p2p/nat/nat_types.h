#pragma once
#include <optional>

#include "base/clock.h"
#include "p2p/core/address.h"
#include "p2p/core/ids.h"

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

}  // namespace p2p
