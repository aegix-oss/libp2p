#include "p2p/nat/nat_detector.h"

#include "base/coroutine/coroutine.h"

namespace p2p {

namespace coro = base::coro;

using P = PortAllocation;

// Derive the NAT label from the current observations. A later binding on a
// second socket can refine the port trend without rerunning the main probes.
NatType NatInfo::nat_type() const {
  // An unresolved mapping can still be destination-dependent when different
  // servers saw different public addresses. Without either clue, stop here.
  if (mapping == MappingBehavior::Unknown && !destination_dependent) {
    return NatType::Unknown;
  }
  // Destination-dependent mapping selects the symmetric family regardless of
  // filtering. Only an increasing or decreasing trend refines that label.
  if (mapping != MappingBehavior::EndpointIndependent) {
    if (allocation.kind == P::Incremental) {
      return NatType::SymmetricEasyInc;
    }
    if (allocation.kind == P::Decremental) {
      return NatType::SymmetricEasyDec;
    }
    return NatType::Symmetric;
  }
  // A stable mapping alone cannot tell which remote sources can reply.
  if (filtering == FilteringBehavior::Unknown) {
    return NatType::Unknown;
  }
  if (filtering == FilteringBehavior::EndpointIndependent) {
    // With unrestricted filtering, compare the entire address first. If only
    // the port is preserved, the public IP differs but the port is unchanged.
    if (mapped == local) {
      return NatType::OpenInternet;
    }
    if (mapped && mapped->port() == local.port()) {
      return NatType::NoPat;
    }
    return NatType::FullCone;
  }
  // Distinguish replies from any port on a contacted IP from replies that
  // must also come from the specific port previously contacted.
  return filtering == FilteringBehavior::AddressDependent
             ? NatType::Restricted
             : NatType::PortRestricted;
}

// Format the current classification on demand. Keep a name for the reserved
// SymUdpFirewall value even though the UDP probes do not infer it.
const char* NatInfo::Type() const {
  switch (nat_type()) {
    case NatType::Unknown:
      return "Unknown";
    case NatType::OpenInternet:
      return "OpenInternet";
    case NatType::NoPat:
      return "NoPat";
    case NatType::FullCone:
      return "FullCone";
    case NatType::Restricted:
      return "Restricted";
    case NatType::PortRestricted:
      return "PortRestricted";
    case NatType::Symmetric:
      return "Symmetric";
    case NatType::SymmetricEasyInc:
      return "SymmetricEasyInc";
    case NatType::SymmetricEasyDec:
      return "SymmetricEasyDec";
    case NatType::SymUdpFirewall:
      return "SymUdpFirewall";
  }
  return "Unknown";
}

// Infer a port pattern from mappings in probe order. Sorting by port would
// erase the direction and could make unrelated allocations look sequential.
Allocation Analyze(uint16_t local, std::span<const Address> samples) {
  // Three observations provide two consecutive steps to compare.
  if (samples.size() < 3) {
    return {};
  }
  bool preserving = true, consistent = true;
  // Keep the difference signed so a decreasing sequence retains its direction.
  int step = samples[1].port() - samples[0].port();
  for (size_t i = 0; i < samples.size(); i++) {
    auto a = samples[i];
    // Reject incomplete samples and mixed public IPs. Different public IPs
    // may allocate ports from independent pools.
    if (!a.port() || !a.host().IsInitialized() ||
        a.host() != samples.front().host()) {
      return {};
    }
    preserving &= a.port() == local;
    if (i && a.port() - samples[i - 1].port() != step) {
      consistent = false;
    }
  }
  // Port preservation also produces a constant step of zero. Recognize it
  // before rejecting other repeated ports that reveal no allocation trend.
  if (preserving) {
    return {P::Preserving, 0, 1};
  }
  // A single four-endpoint server gives too few samples to label random ports.
  if (!consistent) {
    return samples.size() >= 8 ? Allocation{P::Random, 0, 0} : Allocation{};
  }
  // Ignore large jumps and repeated translated ports. The detector only
  // reports nonzero strides with a magnitude of at most 1024.
  if (!step || std::abs(step) > 1024) {
    return {};
  }
  // Unit steps get directional labels. Other accepted steps keep their exact
  // stride. The confidence score reaches its cap after five matching steps.
  return {step == 1    ? P::Incremental
          : step == -1 ? P::Decremental
                       : P::FixedStride,
          step, std::min(1., (samples.size() - 1) / 5.)};
}

// A cached mapping belongs to one live socket and network generation. A new
// socket that happens to reuse the same local port must probe again.
std::optional<NatInfo> NatCache::Lookup(const SharedUdpSocket::Ptr& s,
                                        NetworkId net,
                                        base::Timestamp now,
                                        base::TimeDelta ttl) const {
  // A zero network ID disables reuse. Measure the TTL from the start of the
  // probe and reject both future timestamps and the exact expiration instant.
  if (!s || !net || socket_.lock() != s || info_.network != net ||
      !info_.mapped || !info_.detected_at.IsInitialized() ||
      now < info_.detected_at || now >= info_.detected_at.SaturatingAdd(ttl)) {
    return {};
  }
  return info_;
}

using Task = coro::Task<void>;
// Keep the first occurrence of each complete address. Two ports on the same
// IP remain distinct for target selection and response-source counting.
static void Add(std::vector<Address>& list, Address a) {
  if (std::find(list.begin(), list.end(), a) == list.end()) {
    list.push_back(a);
  }
}

// Check whether OTHER-ADDRESS supplies the alternate IP and port needed
// by Filter and Map. This checks the address pair, not server reachability.
static bool Alternate(const StunProbeResult& probe) {
  // A plain Binding response may omit OTHER-ADDRESS. Skip the alternate
  // tests but keep any observed mapping for comparison across targets.
  if (!probe.initial_binding.message || !probe.initial_binding.message->other) {
    return false;
  }
  auto b = *probe.initial_binding.message->other;

  // Given primary A:p and alternate B:q, require A != B and p != q so
  // A:q changes only the port and B:p changes only the IP relative to A:p.
  // Keep all four addresses in the same family so the comparisons never
  // mix IPv4 and IPv6 observations.
  return b.host() != probe.target.host() && b.port() != probe.target.port() &&
         b.host().family() == probe.target.host().family();
}

static ProbeStatus CompareBinding(const Reply& reply, const NatInfo& n) {
  if (!reply.message || !reply.message->mapped) {
    return reply.timeout ? ProbeStatus::Timeout : ProbeStatus::Error;
  }
  if (reply.local != n.local) {
    return ProbeStatus::LocalChanged;
  }
  return reply.message->mapped == n.mapped ? ProbeStatus::Success
                                           : ProbeStatus::MappingChanged;
}

// Infer which remote sources can send through the current UDP mapping.
// All requests go to the primary server A:p. Contacting an alternate source
// directly could allow its reply through the NAT and bias the result. The
// caller waits for every Filter task to finish before Map sends such traffic.
static Task Filter(StunProbeResult& probe,
                   const Probe& ask,
                   const std::vector<Address>& targets) {
  auto a = probe.target;
  auto& n = probe.nat_info;
  // ask(destination, CHANGE-REQUEST flags, expected reply source) uses the
  // same local socket throughout. Zero flags request a normal Binding reply
  // from A:p. Without a baseline mapping we cannot compare later replies.
  probe.initial_binding = co_await ask(a, ChangeRequest::None, a);
  if (!probe.initial_binding.message ||
      !probe.initial_binding.message->mapped) {
    co_return;
  }
  // Keep the local address and observed public mapping for Map and Summarize
  // even if this server cannot perform the filtering tests.
  n.local = probe.initial_binding.local;
  n.mapped = probe.initial_binding.message->mapped;
  probe.response_sources.push_back(a);
  // OTHER-ADDRESS must supply B:q in the same address family with both
  // a different IP and a different port. A:q then isolates a port change.
  if (!Alternate(probe)) {
    probe.change_both = probe.initial_binding.message->other
                            ? ProbeStatus::InvalidAlternate
                            : ProbeStatus::MissingAlternate;
    co_return;
  }
  auto b = *probe.initial_binding.message->other;
  Address aq(a.host(), b.port());
  // Other probes share this socket. A request to any port on B could admit
  // B:q under address-dependent filtering. A request to A:q could admit
  // A:q even under address-and-port-dependent filtering. The outbound packet
  // alone can grant permission, so check all targets, including silent ones.
  for (auto endpoint : targets) {
    if (endpoint.host() == b.host() || endpoint == aq) {
      probe.change_both = ProbeStatus::TargetOverlap;
      co_return;
    }
  }
  // Test II: set both change-IP (0x04) and change-port (0x02). A reply
  // from B:q for the original mapping shows that a previously uncontacted
  // IP and port can reach us. Record only sources actually observed.
  auto both = co_await ask(a, ChangeRequest::IpAndPort, b);
  probe.change_both = CompareBinding(both, n);
  if (probe.change_both == ProbeStatus::Success) {
    probe.response_sources.push_back(b);
    n.filtering = FilteringBehavior::EndpointIndependent;
  } else if (probe.change_both == ProbeStatus::Timeout) {
    // Test III: change only the reply port (0x02). If A:q succeeds after
    // B:q timed out, the peer IP appears to matter but its port does not.
    // A changed mapping or a non-timeout error leaves filtering Unknown.
    auto port = co_await ask(a, ChangeRequest::Port, aq);
    probe.change_port = CompareBinding(port, n);
    if (probe.change_port == ProbeStatus::Success) {
      probe.response_sources.push_back(aq);
      n.filtering = FilteringBehavior::AddressDependent;
    } else if (probe.change_port == ProbeStatus::Timeout) {
      // Both alternate sources were silent. Recheck A:p to rule out a lost
      // path or an expired mapping before inferring that only the contacted
      // IP and port are allowed. Packet loss or a server that ignores change
      // requests can still produce the same observations.
      auto check = co_await ask(a, ChangeRequest::None, a);
      probe.filter_check = CompareBinding(check, n);
      if (probe.filter_check == ProbeStatus::Success) {
        n.filtering = FilteringBehavior::AddressPortDependent;
      }
    }
  }
  if (n.filtering != FilteringBehavior::Unknown) {
    n.filtering_confidence = FilteringConfidence::SingleSource;
  }
}

// Compare the public mappings observed by different destinations on one
// local socket. Filter already obtained the baseline from A:p. Only after
// all filtering tests finish can we send directly to the other destinations.
static Task Map(StunProbeResult& probe, const Probe& ask) {
  // Without a usable OTHER-ADDRESS (B:q), keep the initial observation for
  // cross-target comparison in Summarize and skip this four-address test.
  if (!Alternate(probe)) {
    co_return;
  }
  auto a = probe.target, b = *probe.initial_binding.message->other;
  Address aq(a.host(), b.port()), bp(b.host(), a.port());
  auto& n = probe.nat_info;

  // Each ordinary Binding request (flags = 0) expects a reply from its own
  // destination. Change only the destination IP from A:p to B:p. A different
  // local address would introduce a second variable, invalidating the test.
  auto second = co_await ask(bp, ChangeRequest::None, bp);
  if (!second.message || second.local != n.local) {
    co_return;
  }
  Add(probe.response_sources, bp);

  // Keep IP B and change only the port from p to q. Filter may already have
  // received a reply from B:q, so Add counts this source only once.
  auto third = co_await ask(b, ChangeRequest::None, b);
  if (!third.message || third.local != n.local) {
    co_return;
  }
  Add(probe.response_sources, b);

  // Compare complete public IP:port pairs. Reusing the baseline at both
  // destinations is consistent with endpoint-independent mapping.
  auto x = *second.message->mapped, y = *third.message->mapped;
  if (n.mapped == x && x == y) {
    n.mapping = MappingBehavior::EndpointIndependent;
  } else if (n.mapped != x) {
    // Changing the IP changed the mapping. If changing the port on B also
    // changes it, the mapping depends on both destination IP and port.
    n.mapping = x == y ? MappingBehavior::AddressDependent
                       : MappingBehavior::AddressPortDependent;
  }
  // If A:p and B:p agree but B:q differs, neither branch above applies.
  // Leave mapping Unknown and still collect the fourth allocation sample.
  auto fourth = co_await ask(aq, ChangeRequest::None, aq);

  // Revisit A:p even if A:q failed. A missing reply, a new local address
  // or a changed baseline makes the earlier comparisons unreliable. Clear
  // both behaviors and the mapping so Summarize skips this entire probe.
  auto final = co_await ask(a, ChangeRequest::None, a);
  probe.final_check = CompareBinding(final, n);
  if (probe.final_check != ProbeStatus::Success) {
    probe.unstable_binding = true;
    n.mapping = MappingBehavior::Unknown;
    n.filtering = FilteringBehavior::Unknown;
    n.filtering_confidence = FilteringConfidence::None;
    n.mapped.reset();
    co_return;
  }

  // A:q is optional for mapping classification. Analyze port allocation in
  // request order (A:p, B:p, B:q, A:q), excluding the repeated control A:p.
  if (fourth.message && fourth.local == n.local) {
    Add(probe.response_sources, aq);
    std::array samples{*n.mapped, x, y, *fourth.message->mapped};
    n.allocation = Analyze(n.local.port(), samples);
  }
}

// Combine observations from one socket after all probes finish. Preserve
// per-target results for diagnostics, even when the aggregate is ambiguous.
static void Summarize(NatDetectionResult& result) {
  auto& n = result.nat_info;
  std::vector<Address> response_sources;
  bool mapping_conflict = false, changed = false;
  std::optional<base::IpAddress> filter_host;
  bool corroborated = false;
  std::optional<base::IpAddress> first_host;
  bool different_hosts = false;

  // Visit targets in input order, independent of when their replies arrived.
  // Skip missing or invalidated baselines before counting any of their sources.
  for (const auto& probe : result.probe_results) {
    const auto& v = probe.nat_info;
    if (!v.mapped) {
      continue;
    }
    ++result.valid_target_count;

    // Track distinct primary IPs separately from actual reply IP:port pairs.
    // Two ports on one IP can add two sources but cannot test an IP change.
    if (!first_host) {
      first_host = probe.target.host();
    }
    different_hosts |= probe.target.host() != *first_host;
    for (auto source : probe.response_sources) {
      Add(response_sources, source);
    }

    // Keep the first valid local and public addresses as reference values.
    // A port-only change sets changed without setting multiple_public_ips.
    if (!n.mapped) {
      n.local = v.local;
      n.mapped = v.mapped;
    }
    result.multiple_local_endpoints |= v.local != n.local;
    result.multiple_public_ips |= v.mapped->host() != n.mapped->host();
    changed |= v.mapped != n.mapped;

    // Unknown contributes no classification. Retain any evidence of
    // destination dependence even if probes disagree about the exact kind.
    // Remember conflicts before replacing the candidate and its allocation
    // with those from the latest probe that classified the mapping.
    if (v.mapping != MappingBehavior::Unknown) {
      n.destination_dependent |=
          v.mapping == MappingBehavior::AddressDependent ||
          v.mapping == MappingBehavior::AddressPortDependent;
      mapping_conflict |=
          n.mapping != MappingBehavior::Unknown && n.mapping != v.mapping;
      n.mapping = v.mapping;
      n.allocation = v.allocation;
    }

    // Filtering is independent of mapping. A probe can classify one without
    // classifying the other, so track disagreements separately.
    if (v.filtering != FilteringBehavior::Unknown) {
      if (!filter_host) {
        filter_host = probe.target.host();
      }
      corroborated |= probe.target.host() != *filter_host;
      result.filtering_conflict |= n.filtering != FilteringBehavior::Unknown &&
                                   n.filtering != v.filtering;
      n.filtering = v.filtering;
    }
  }
  result.distinct_source_count = response_sources.size();
  // A single server can supply several reply sources. Require at least two
  // distinct sources and one consistent local address before inferring NAT
  // behavior. Keep the reference addresses and counts for diagnostics.
  if (response_sources.size() < 2 || result.multiple_local_endpoints) {
    n.destination_dependent = false;
    n.mapping = MappingBehavior::Unknown;
    n.filtering = FilteringBehavior::Unknown;
    n.allocation = {};
    return;
  }
  // Conflicting filtering results invalidate only the filtering conclusion.
  if (result.filtering_conflict) {
    n.filtering = FilteringBehavior::Unknown;
  } else if (filter_host) {
    n.filtering_confidence = corroborated ? FilteringConfidence::Corroborated
                                          : FilteringConfidence::SingleSource;
  }
  // Ordinary servers may lack OTHER-ADDRESS. If distinct primary IPs saw
  // the same public address and port, infer endpoint independence only
  // when no individual probe supplied a mapping classification.
  if (!changed && different_hosts && n.mapping == MappingBehavior::Unknown) {
    n.mapping = MappingBehavior::EndpointIndependent;
  }

  // A changed public mapping across targets is evidence of destination
  // dependence. Without controlled IP and port changes, it cannot tell
  // address-dependent from address-and-port-dependent mapping.
  n.destination_dependent |= changed;
  // Drop the precise classification and its port pattern on disagreement,
  // including when cross-target observations contradict endpoint independence.
  if (mapping_conflict ||
      (changed && n.mapping == MappingBehavior::EndpointIndependent)) {
    n.mapping = MappingBehavior::Unknown;
    n.allocation = {};
  }
  // Different public IPs may use separate port pools. Keep the mapping
  // behavior but do not extrapolate one port sequence across those pools.
  if (result.multiple_public_ips) {
    n.allocation = {};
  }
}

NatDetectionResult SummarizeNatPath(const NatDetectionResult& round,
                                    base::IpAddress local,
                                    base::IpAddress external) {
  NatDetectionResult result;
  result.nat_info.network = round.nat_info.network;
  result.nat_info.detected_at = round.nat_info.detected_at;
  for (const auto& probe : round.probe_results) {
    const auto& n = probe.nat_info;
    if (n.mapped && n.local.host() == local && n.mapped->host() == external) {
      result.probe_results.push_back(probe);
    }
  }
  Summarize(result);
  return result;
}

// Run a single detection round using the supplied Binding operation. Both
// live sockets and test models follow the same ordering and aggregation rules.
coro::Task<NatDetectionResult> ProbeNatBehavior(std::vector<Address> input,
                                                Probe ask,
                                                NetworkId net) {
  // Capture one network generation and start time for all per-target results.
  // Time spent waiting for replies counts against the cache lifetime.
  NatDetectionResult result;
  result.nat_info.network = net;
  result.nat_info.detected_at = base::Clock::Get()->Now();
  std::vector<Address> targets;
  // Skip uninitialized addresses and zero ports. Deduplicate before launching
  // tasks so repeated inputs cannot inflate the count of valid targets.
  for (auto a : input) {
    if (a.port() && a.host().IsInitialized()) {
      Add(targets, a);
    }
  }
  if (targets.empty()) {
    co_return result;
  }
  // Allocate all result slots before handing references to coroutines. Each
  // task writes its own slot, preserving input order across suspensions.
  result.probe_results.resize(targets.size());
  std::vector<Task> filters, mappings;
  for (size_t i = 0; i < targets.size(); ++i) {
    auto& probe = result.probe_results[i];
    probe.target = targets[i];
    probe.nat_info = result.nat_info;
    filters.push_back(Filter(probe, ask, targets));
  }
  // Run filtering concurrently across targets. Starting even one mapping
  // test early could open a return path still under test by another target.
  co_await coro::allOf(std::move(filters));
  // No active traffic to OTHER-ADDRESS until every filter has finished.
  for (auto& probe : result.probe_results) {
    mappings.push_back(Map(probe, ask));
  }
  co_await coro::allOf(std::move(mappings));
  // Read the per-target observations only after every mapping task returns.
  Summarize(result);
  co_return result;
}

// Use the same evidence requirements for a single target. One server may
// supply several reply sources through its alternate addresses.
coro::Task<NatInfo> Measure(Address a, Probe ask, NetworkId net) {
  std::vector<Address> targets{a};
  auto result =
      co_await ProbeNatBehavior(std::move(targets), std::move(ask), net);
  co_return result.nat_info;
}

// Use a second local port to check the direction of public port allocation.
// Keep the primary mapping and all per-target measurements unchanged.
void ApplyExtra(NatDetectionResult& s, const Reply& extra) {
  // Record the attempt for diagnostics even when it cannot refine the trend.
  s.extra_binding = extra;
  auto& n = s.nat_info;
  // Require at least two valid primary targets on one local path and one
  // public IP. The extra socket must change the local port while keeping both
  // the local IP and observed public IP fixed.
  if (!n.destination_dependent || !extra.message || !extra.message->mapped ||
      !n.mapped || s.multiple_public_ips || s.multiple_local_endpoints ||
      s.valid_target_count < 2 || extra.local.host() != n.local.host() ||
      extra.local.port() == n.local.port() ||
      extra.message->mapped->host() != n.mapped->host()) {
    return;
  }
  // Use the range of primary mappings because concurrent requests may reach
  // the NAT in a different order from the configured target list.
  int lo = 65535, hi = 0;
  for (auto& probe : s.probe_results) {
    if (auto m = probe.nat_info.mapped) {
      lo = std::min(lo, int(m->port()));
      hi = std::max(hi, int(m->port()));
    }
  }
  // An extra socket gives only a directional hint, never an exact stride.
  // EasyTier's direction heuristic uses a narrow initial range and an extra
  // port just outside it. Distant allocations give no useful direction.
  if (hi == lo || hi - lo > 15) {
    return;
  }
  // Only a new port 1 to 99 positions outside the range suggests a direction.
  // A port inside the range or too far away leaves the trend unknown.
  int p = extra.message->mapped->port();
  P trend = P::Unknown;
  if (p > hi && p - hi < 100) {
    trend = P::Incremental;
  }
  if (p < lo && lo - p < 100) {
    trend = P::Decremental;
  }
  // Give a new hint low confidence and no measured step. Keep an agreeing
  // estimate intact. Clear a prior pattern if the extra observation conflicts
  // with it or supplies no direction after passing the range checks.
  if (n.allocation.kind == P::Unknown && trend != P::Unknown) {
    n.allocation = {trend, 0, 0.25};
  } else if (n.allocation.kind != trend) {
    n.allocation = {};
  }
}

// Probe all targets on the caller's socket. A second socket is optional and
// serves only to refine a destination-dependent IPv4 port allocation trend.
coro::Task<NatDetectionResult> DetectNatType(SharedUdpSocket::Ptr s,
                                             std::vector<Address> targets,
                                             NetworkId net,
                                             int ms) {
  // Capture the primary socket for the entire round. A filtering test can
  // expect a response from a different address than the request destination.
  Probe ask = [s, ms](Address t, ChangeRequest change, Address expected) {
    return Bind(s, t, change, expected, ms);
  };
  auto result =
      co_await ProbeNatBehavior(std::move(targets), std::move(ask), net);
  // A single valid target may classify mapping behavior, but it cannot supply
  // the cross-target range required by ApplyExtra.
  if (!result.nat_info.destination_dependent || result.valid_target_count < 2 ||
      !result.nat_info.local.host().IsIPv4()) {
    co_return result;
  }
  // Keep the measured local IP and let the OS assign a new port. Failure to
  // open this temporary socket leaves the primary result usable.
  auto other =
      SharedUdpSocket::Open(s->executor(), {result.nat_info.local.host(), 0},
                            {}, std::make_shared<PendingBudget>());
  if (!other.ok()) {
    co_return result;
  }
  // Save the completion event while the temporary socket still exists.
  auto closed_event = (*other)->closed_event();
  // Retry only targets with usable primary observations. Stop at the first
  // Binding response even if ApplyExtra cannot infer a direction from it.
  for (auto& probe : result.probe_results) {
    if (!probe.nat_info.mapped) {
      continue;
    }
    result.extra_target = probe.target;
    auto reply = co_await Bind(*other, probe.target, ChangeRequest::None,
                               probe.target, ms);
    ApplyExtra(result, reply);
    if (reply.message) {
      break;
    }
  }
  // Dropping the last reference starts asynchronous closure. Wait for the
  // temporary socket to finish closing before returning the primary result.
  other->reset();
  co_await *closed_event;
  co_return result;
}

// The single-target overload returns only the NAT summary. It never opens a
// second socket because the extra-port comparison needs two valid targets.
coro::Task<NatInfo> DetectNatType(SharedUdpSocket::Ptr s,
                                  Address target,
                                  NetworkId net,
                                  int ms) {
  Probe ask = [s, ms](Address t, ChangeRequest change, Address expected) {
    return Bind(s, t, change, expected, ms);
  };
  co_return co_await Measure(target, std::move(ask), net);
}
}  // namespace p2p
