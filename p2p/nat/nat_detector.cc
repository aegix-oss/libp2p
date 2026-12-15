#include "p2p/nat/nat_detector.h"

#include "base/coroutine/coroutine.h"

namespace p2p {

namespace coro = base::coro;

using P = PortAllocation;

NatType NatInfo::nat_type() const {
  if (mapping == MappingBehavior::Unknown && !destination_dependent) {
    return NatType::Unknown;
  }
  if (mapping != MappingBehavior::EndpointIndependent) {
    if (allocation.kind == P::Incremental) {
      return NatType::SymmetricEasyInc;
    }
    if (allocation.kind == P::Decremental) {
      return NatType::SymmetricEasyDec;
    }
    return NatType::Symmetric;
  }
  if (filtering == FilteringBehavior::Unknown) {
    return NatType::Unknown;
  }
  if (filtering == FilteringBehavior::EndpointIndependent) {
    if (mapped == local) {
      return NatType::OpenInternet;
    }
    if (mapped && mapped->port() == local.port()) {
      return NatType::NoPat;
    }
    return NatType::FullCone;
  }
  return filtering == FilteringBehavior::AddressDependent
             ? NatType::Restricted
             : NatType::PortRestricted;
}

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

Allocation Analyze(uint16_t local, std::span<const Address> samples) {
  if (samples.size() < 3) {
    return {};
  }
  bool preserving = true, consistent = true;
  int step = samples[1].port() - samples[0].port();
  for (size_t i = 0; i < samples.size(); i++) {
    auto a = samples[i];
    if (!a.port() || !a.host().IsInitialized() ||
        a.host() != samples.front().host()) {
      return {};
    }
    preserving &= a.port() == local;
    if (i && a.port() - samples[i - 1].port() != step) {
      consistent = false;
    }
  }
  if (preserving) {
    return {P::Preserving, 0, 1};
  }
  // A single four-endpoint server gives too few samples to label random ports.
  if (!consistent) {
    return samples.size() >= 8 ? Allocation{P::Random, 0, 0} : Allocation{};
  }
  if (!step || std::abs(step) > 1024) {
    return {};
  }
  return {step == 1    ? P::Incremental
          : step == -1 ? P::Decremental
                       : P::FixedStride,
          step, std::min(1., (samples.size() - 1) / 5.)};
}

std::optional<NatInfo> NatCache::Lookup(const SharedUdpSocket::Ptr& s,
                                        NetworkId net,
                                        base::Timestamp now,
                                        base::TimeDelta ttl) const {
  if (!s || !net || socket_.lock() != s || info_.network != net ||
      !info_.mapped || !info_.detected_at.IsInitialized() ||
      now < info_.detected_at || now >= info_.detected_at.SaturatingAdd(ttl)) {
    return {};
  }
  return info_;
}

using Task = coro::Task<void>;
static void Add(std::vector<Address>& list, Address a) {
  if (std::find(list.begin(), list.end(), a) == list.end()) {
    list.push_back(a);
  }
}

static bool Alternate(const StunProbeResult& probe) {
  if (!probe.initial_binding.message || !probe.initial_binding.message->other) {
    return false;
  }
  auto b = *probe.initial_binding.message->other;
  return b.host() != probe.target.host() && b.port() != probe.target.port() &&
         b.host().family() == probe.target.host().family();
}

static Task Filter(StunProbeResult& probe,
                   const Probe& ask,
                   const std::vector<Address>& targets) {
  auto a = probe.target;
  auto& n = probe.nat_info;
  probe.initial_binding = co_await ask(a, 0, a);
  if (!probe.initial_binding.message ||
      !probe.initial_binding.message->mapped) {
    co_return;
  }
  n.local = probe.initial_binding.local;
  n.mapped = probe.initial_binding.message->mapped;
  probe.response_sources.push_back(a);
  if (!Alternate(probe)) {
    co_return;
  }
  auto b = *probe.initial_binding.message->other;
  Address aq(a.host(), b.port());
  // Another primary can open the filter for this alternate even on timeout.
  for (auto endpoint : targets) {
    if (endpoint.host() == b.host() || endpoint == aq) {
      co_return;
    }
  }
  // Send only to the primary endpoint. Ask for a reply from a new IP and
  // port first, then change just the port if the first test times out.
  auto both = co_await ask(a, 6, b);
  if (both.message && both.message->mapped == n.mapped) {
    probe.response_sources.push_back(b);
    n.filtering = FilteringBehavior::EndpointIndependent;
  } else if (both.timeout) {
    auto port = co_await ask(a, 2, aq);
    if (port.message && port.message->mapped == n.mapped) {
      probe.response_sources.push_back(aq);
      n.filtering = FilteringBehavior::AddressDependent;
    } else if (port.timeout) {
      // Two timeouts can also mean the path went away. Require a fresh
      // primary reply with the original mapping before inferring APDF.
      auto check = co_await ask(a, 0, a);
      if (check.message && check.message->mapped == n.mapped) {
        n.filtering = FilteringBehavior::AddressPortDependent;
      }
    }
  }
}

static Task Map(StunProbeResult& probe, const Probe& ask) {
  if (!Alternate(probe)) {
    co_return;
  }
  auto a = probe.target, b = *probe.initial_binding.message->other;
  Address aq(a.host(), b.port()), bp(b.host(), a.port());
  auto& n = probe.nat_info;
  // Compare A:p with B:p to isolate the destination IP, then B:p with B:q
  // to isolate the port. All replies must arrive on the same local endpoint.
  auto second = co_await ask(bp, 0, bp);
  if (!second.message || second.local != n.local) {
    co_return;
  }
  Add(probe.response_sources, bp);
  auto third = co_await ask(b, 0, b);
  if (!third.message || third.local != n.local) {
    co_return;
  }
  Add(probe.response_sources, b);
  auto x = *second.message->mapped, y = *third.message->mapped;
  if (n.mapped == x && x == y) {
    n.mapping = MappingBehavior::EndpointIndependent;
  } else if (n.mapped != x) {
    n.mapping = x == y ? MappingBehavior::AddressDependent
                       : MappingBehavior::AddressPortDependent;
  }
  auto fourth = co_await ask(aq, 0, aq);
  // Revisit the original target. A mapping that expired during the tests
  // could otherwise look like a destination-dependent mapping.
  auto final = co_await ask(a, 0, a);
  if (!final.message || final.local != n.local ||
      final.message->mapped != n.mapped) {
    probe.unstable_binding = true;
    n.mapping = MappingBehavior::Unknown;
    n.filtering = FilteringBehavior::Unknown;
    n.mapped.reset();
    co_return;
  }
  if (fourth.message && fourth.local == n.local) {
    Add(probe.response_sources, aq);
    std::array samples{*n.mapped, x, y, *fourth.message->mapped};
    n.allocation = Analyze(n.local.port(), samples);
  }
}

static void Summarize(NatDetectionResult& result) {
  auto& n = result.nat_info;
  std::vector<Address> response_sources;
  bool mapping_conflict = false, filter_conflict = false, changed = false;
  std::optional<base::IpAddress> first_host;
  bool different_hosts = false;
  for (const auto& probe : result.probe_results) {
    const auto& v = probe.nat_info;
    if (!v.mapped) {
      continue;
    }
    ++result.valid_target_count;
    if (!first_host) {
      first_host = probe.target.host();
    }
    different_hosts |= probe.target.host() != *first_host;
    for (auto source : probe.response_sources) {
      Add(response_sources, source);
    }
    if (!n.mapped) {
      n.local = v.local;
      n.mapped = v.mapped;
    }
    result.multiple_local_endpoints |= v.local != n.local;
    result.multiple_public_ips |= v.mapped->host() != n.mapped->host();
    changed |= v.mapped != n.mapped;
    if (v.mapping != MappingBehavior::Unknown) {
      n.destination_dependent |=
          v.mapping == MappingBehavior::AddressDependent ||
          v.mapping == MappingBehavior::AddressPortDependent;
      mapping_conflict |=
          n.mapping != MappingBehavior::Unknown && n.mapping != v.mapping;
      n.mapping = v.mapping;
      n.allocation = v.allocation;
    }
    if (v.filtering != FilteringBehavior::Unknown) {
      filter_conflict |= n.filtering != FilteringBehavior::Unknown &&
                         n.filtering != v.filtering;
      n.filtering = v.filtering;
    }
  }
  result.distinct_source_count = response_sources.size();
  // Count actual response endpoints rather than configured server names.
  // One behavior-discovery server can supply several distinct sources.
  if (response_sources.size() < 2 || result.multiple_local_endpoints) {
    n.destination_dependent = false;
    n.mapping = MappingBehavior::Unknown;
    n.filtering = FilteringBehavior::Unknown;
    n.allocation = {};
    return;
  }
  if (filter_conflict) {
    n.filtering = FilteringBehavior::Unknown;
  }
  if (!changed && different_hosts && n.mapping == MappingBehavior::Unknown) {
    n.mapping = MappingBehavior::EndpointIndependent;
  }
  // Different ordinary targets prove dependence, but cannot in general
  // distinguish address-only from address-and-port dependence.
  n.destination_dependent |= changed;
  if (mapping_conflict ||
      (changed && n.mapping == MappingBehavior::EndpointIndependent)) {
    n.mapping = MappingBehavior::Unknown;
    n.allocation = {};
  }
  if (result.multiple_public_ips) {
    n.allocation = {};
  }
}

coro::Task<NatDetectionResult> ProbeNatBehavior(std::vector<Address> input,
                                                Probe ask,
                                                NetworkId net) {
  NatDetectionResult result;
  result.nat_info.network = net;
  result.nat_info.detected_at = base::Clock::Get()->Now();
  std::vector<Address> targets;
  for (auto a : input) {
    if (a.port() && a.host().IsInitialized()) {
      Add(targets, a);
    }
  }
  if (targets.empty()) {
    co_return result;
  }
  result.probe_results.resize(targets.size());
  std::vector<Task> filters, mappings;
  for (size_t i = 0; i < targets.size(); ++i) {
    auto& probe = result.probe_results[i];
    probe.target = targets[i];
    probe.nat_info = result.nat_info;
    filters.push_back(Filter(probe, ask, targets));
  }
  co_await coro::allOf(std::move(filters));
  // No active traffic to OTHER-ADDRESS until every filter has finished.
  for (auto& probe : result.probe_results) {
    mappings.push_back(Map(probe, ask));
  }
  co_await coro::allOf(std::move(mappings));
  Summarize(result);
  co_return result;
}

coro::Task<NatInfo> Measure(Address a, Probe ask, NetworkId net) {
  std::vector<Address> targets{a};
  auto result =
      co_await ProbeNatBehavior(std::move(targets), std::move(ask), net);
  co_return result.nat_info;
}

void ApplyExtra(NatDetectionResult& s, const Reply& extra) {
  s.extra_binding = extra;
  auto& n = s.nat_info;
  if (!n.destination_dependent || !extra.message || !extra.message->mapped ||
      !n.mapped || s.multiple_public_ips || s.multiple_local_endpoints ||
      s.valid_target_count < 2 || extra.local.host() != n.local.host() ||
      extra.local.port() == n.local.port() ||
      extra.message->mapped->host() != n.mapped->host()) {
    return;
  }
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
  int p = extra.message->mapped->port();
  P trend = P::Unknown;
  if (p > hi && p - hi < 100) {
    trend = P::Incremental;
  }
  if (p < lo && lo - p < 100) {
    trend = P::Decremental;
  }
  if (n.allocation.kind == P::Unknown && trend != P::Unknown) {
    n.allocation = {trend, 0, 0.25};
  } else if (n.allocation.kind != trend) {
    n.allocation = {};
  }
}

coro::Task<NatDetectionResult> DetectNatType(SharedUdpSocket::Ptr s,
                                             std::vector<Address> targets,
                                             NetworkId net,
                                             int ms) {
  Probe ask = [s, ms](Address t, unsigned change, Address expected) {
    return Bind(s, t, change, expected, ms);
  };
  auto result =
      co_await ProbeNatBehavior(std::move(targets), std::move(ask), net);
  if (!result.nat_info.destination_dependent || result.valid_target_count < 2 ||
      !result.nat_info.local.host().IsIPv4()) {
    co_return result;
  }
  auto other =
      SharedUdpSocket::Open(s->executor(), {result.nat_info.local.host(), 0},
                            {}, std::make_shared<PendingBudget>());
  if (!other.ok()) {
    co_return result;
  }
  auto closed_event = (*other)->closed_event();
  for (auto& probe : result.probe_results) {
    if (!probe.nat_info.mapped) {
      continue;
    }
    result.extra_target = probe.target;
    auto reply = co_await Bind(*other, probe.target, 0, probe.target, ms);
    ApplyExtra(result, reply);
    if (reply.message) {
      break;
    }
  }
  other->reset();
  co_await *closed_event;
  co_return result;
}

coro::Task<NatInfo> DetectNatType(SharedUdpSocket::Ptr s,
                                  Address target,
                                  NetworkId net,
                                  int ms) {
  Probe ask = [s, ms](Address t, unsigned change, Address expected) {
    return Bind(s, t, change, expected, ms);
  };
  co_return co_await Measure(target, std::move(ask), net);
}
}  // namespace p2p
