#include <algorithm>
#include <charconv>
#include <iostream>
#include <map>
#include <random>
#include <sstream>
#include <tuple>

#include "base/coroutine/coroutine.h"
#include "base/examples/console_logger.h"
#include "base/network/dns_resolver.h"
#include "p2p/nat/nat_detector.h"
#ifdef _WIN32
#include <windns.h>
#include <windows.h>
#else
#include <arpa/nameser.h>
#include <resolv.h>
#endif

namespace {

using namespace p2p;
namespace coro = base::coro;

// Resolve backup servers only if the preceding round was inconclusive.
const std::vector<std::string> kDefaultRounds[] = {
    {"stun.miwifi.com", "211.159.178.231:8489", "stun.225284.xyz"},
    {"stun.miwifi.com", "stun.mixvoip.com"},
    {"stun.mixvoip.com", "stun.sip.us"},
};

// TXT bootstrap runs before the executor starts. Address resolution uses base.
std::string Bootstrap() {
  std::string out;
#ifdef _WIN32
  PDNS_RECORDA list = nullptr;
  if (DnsQuery_A("stun.easytier.cn", DNS_TYPE_TEXT, DNS_QUERY_STANDARD, nullptr,
                 &list, nullptr) == 0) {
    for (auto p = list; p; p = p->pNext) {
      if (p->wType == DNS_TYPE_TEXT) {
        for (DWORD i = 0; i < p->Data.TXT.dwStringCount; i++) {
          out += std::string(p->Data.TXT.pStringArray[i]) + " ";
        }
      }
    }
    DnsRecordListFree(list, DnsFreeRecordList);
  }
#else
  unsigned char buf[4096];
  ns_msg msg;
  int n = res_query("stun.easytier.cn", ns_c_in, ns_t_txt, buf, sizeof buf);
  if (n > 0 && n <= int(sizeof buf) && ns_initparse(buf, n, &msg) == 0) {
    for (int i = 0; i < ns_msg_count(msg, ns_s_an); ++i) {
      ns_rr rr;
      if (ns_parserr(&msg, ns_s_an, i, &rr) || ns_rr_type(rr) != ns_t_txt) {
        continue;
      }
      auto p = ns_rr_rdata(rr), end = p + ns_rr_rdlen(rr);
      while (p < end) {
        auto len = *p++;
        if (end - p < len) {
          break;
        }
        out.append(reinterpret_cast<const char*>(p), len);
        out += " ";
        p += len;
      }
    }
  }
#endif
  return out;
}

bool Parse(std::string s, StunInfo& server) {
  auto pos = s.find(':');
  server.host = s.substr(0, pos);
  if (server.host.empty()) {
    return false;
  }
  if (pos == s.npos) {
    return true;
  }
  auto end = s.data() + s.size();
  auto r = std::from_chars(s.data() + pos + 1, end, server.port);
  return r.ec == std::errc{} && r.ptr == end && server.port;
}

void PrintRound(const NatDetectionResult&, const std::vector<std::string>&);
void PrintSummary(const NatInfo&);

coro::Task<void> Run(base::Executor& e,
                     const std::vector<std::string>& names,
                     int& code) {
  auto dns = base::DnsResolver::Open(e);
  if (!dns.ok()) {
    e.Stop();
    co_return;
  }
  std::map<std::string, std::vector<Address>> pools;
  std::mt19937 random(std::random_device{}());
  // Rank complete rounds only. Never copy a filtering result between ports.
  auto rank = [](const NatDetectionResult& r) {
    return std::tuple{r.nat_info.nat_type() != NatType::Unknown,
                      r.nat_info.filtering != FilteringBehavior::Unknown,
                      r.nat_info.mapping != MappingBehavior::Unknown,
                      r.valid_target_count};
  };
  NatDetectionResult best;
  int selected = 0;
  // Reserve earlier ports until all rounds finish to prevent immediate reuse.
  std::vector<SharedUdpSocket::Ptr> sockets;
  constexpr int kRounds = std::size(kDefaultRounds);
  for (int round = 0; round < kRounds; ++round) {
    std::vector<Address> targets;
    std::vector<std::string> labels;
    const auto& servers = names.empty() ? kDefaultRounds[round] : names;
    for (const auto& name : servers) {
      auto& pool = pools[name];
      if (pool.empty()) {
        StunInfo server;
        if (!Parse(name, server)) {
          std::cerr << name << " invalid endpoint\n";
          continue;
        }
        auto addresses =
            co_await (*dns)->async_resolve(server.host, server.port, AF_INET);
        if (!addresses.ok() || addresses->empty()) {
          std::cerr << name << " DNS failed\n";
          continue;
        }
        for (auto a : *addresses) {
          if (std::find(pool.begin(), pool.end(), a) == pool.end()) {
            pool.push_back(a);
          }
        }
        std::shuffle(pool.begin(), pool.end(), random);
      }
      auto a = pool[round % pool.size()];
      if (std::find(targets.begin(), targets.end(), a) == targets.end()) {
        targets.push_back(a);
        labels.push_back(name);
      }
    }
    if (targets.empty()) {
      continue;
    }
    auto io = SharedUdpSocket::Open(e, {base::IpAddress::Any4(), 0}, {},
                                    std::make_shared<PendingBudget>());
    if (!io.ok()) {
      std::cerr << "Cannot open UDP socket\n";
      break;
    }
    sockets.push_back(*io);
    std::cout << "Round " << round + 1 << "/" << kRounds
              << (round ? " (retry)" : "")
              << " STUN targets: " << targets.size()
              << " Primary socket: " << (*io)->local().ToString() << std::endl;
    auto current = co_await DetectNatType(*io, std::move(targets));
    PrintRound(current, labels);
    if (names.empty() && current.nat_info.mapped) {
      const auto& path =
          best.nat_info.mapped ? best.nat_info : current.nat_info;
      if (current.multiple_public_ips || current.multiple_local_endpoints ||
          path.mapped->host() != current.nat_info.mapped->host() ||
          path.local.host() != current.nat_info.local.host()) {
        std::cout << "Selecting network path " << path.local.ToString()
                  << " -> " << path.mapped->ToString() << " (IP match only)\n";
        current =
            SummarizeNatPath(current, path.local.host(), path.mapped->host());
        if (!current.valid_target_count) {
          continue;
        }
      }
    }
    PrintSummary(current.nat_info);
    bool done = current.nat_info.filtering != FilteringBehavior::Unknown;
    if (!selected || rank(current) > rank(best)) {
      best = std::move(current);
      selected = round + 1;
    }
    if (done) {
      break;
    }
  }
  for (auto& socket : sockets) {
    auto closed = socket->closed_event();
    socket.reset();
    co_await *closed;
  }
  auto closed = co_await (*dns)->async_close();
  if (selected) {
    std::cout << "Selected round " << selected << " ";
    PrintSummary(best.nat_info);
    code = closed.ok() && best.valid_target_count ? 0 : 1;
  }
  e.Stop();
}

constexpr const char* map[] = {"Unknown", "EIM", "ADM", "APDM"};
constexpr const char* filter[] = {"Unknown", "EIF", "ADF", "APDF"};

void PrintRound(const NatDetectionResult& result,
                const std::vector<std::string>& labels) {
  constexpr const char* status[] = {"skipped",          "ok",
                                    "timeout",          "error",
                                    "mapping-changed",  "local-changed",
                                    "no-other-address", "invalid-other-address",
                                    "target-overlap"};
  for (size_t i = 0; i < result.probe_results.size(); i++) {
    auto& probe = result.probe_results[i];
    auto& v = probe.nat_info;
    std::cout << labels[i] << " (" << probe.target.ToString() << ") ";
    if (probe.initial_binding.message) {
      std::cout << "change-both=" << status[int(probe.change_both)]
                << " change-port=" << status[int(probe.change_port)]
                << " filter-check=" << status[int(probe.filter_check)]
                << " final-check=" << status[int(probe.final_check)] << " ";
    }
    if (!v.mapped) {
      std::cout << (probe.unstable_binding          ? "unstable binding"
                    : probe.initial_binding.timeout ? "timeout"
                                                    : "binding failed")
                << '\n';
      continue;
    }
    std::cout << "local=" << v.local.ToString()
              << " mapped=" << v.mapped->ToString()
              << " mapping=" << map[int(v.mapping)]
              << " filtering=" << filter[int(v.filtering)] << '\n';
  }
  auto& n = result.nat_info;
  if (result.filtering_conflict) {
    std::cout << "Conflicting filtering results.\n";
  }
  std::cout << "Valid targets: " << result.valid_target_count << "/"
            << result.probe_results.size()
            << " distinct response endpoints=" << result.distinct_source_count
            << '\n';
  if (result.multiple_public_ips) {
    std::cout << "Multiple public IPs; no shared port trend.\n";
  }
  if (result.multiple_local_endpoints) {
    std::cout << "Multiple local addresses; classification withheld.\n";
  }
  if (result.distinct_source_count < 2) {
    std::cout << "Fewer than two distinct response endpoints.\n";
  }
  if (n.destination_dependent && n.mapping == MappingBehavior::Unknown) {
    std::cout << "Mappings differ; ADM versus APDM unresolved.\n";
  }
  if (result.extra_target) {
    std::cout << "Extra socket -> " << result.extra_target->ToString();
    if (result.extra_binding.message) {
      std::cout << " local=" << result.extra_binding.local.ToString()
                << " mapped="
                << result.extra_binding.message->mapped->ToString();
    } else {
      std::cout << (result.extra_binding.timeout ? " timeout"
                                                 : " binding failed");
    }
    std::cout << '\n';
  }
}

void PrintSummary(const NatInfo& n) {
  constexpr const char* confidence[] = {"none", "single-source",
                                        "corroborated"};
  constexpr const char* kinds[] = {"Unknown",     "Preserving",  "Incremental",
                                   "Decremental", "FixedStride", "Random"};
  std::cout << "mapping=" << map[int(n.mapping)]
            << " filtering=" << filter[int(n.filtering)] << " NAT=" << n.Type()
            << " allocation=" << kinds[int(n.allocation.kind)]
            << " stride=" << n.allocation.stride
            << " allocation_confidence=" << n.allocation.confidence
            << " filtering_confidence="
            << confidence[int(n.filtering_confidence)] << std::endl;
}
}  // namespace

int main(int argc, char** argv) {
  base::examples::InstallConsoleLogger(base::LogLevel::Info);
  std::vector<std::string> names(argv + 1, argv + argc);
  if (names.size() == 1 && names.front() == "--easytier") {
    names.clear();
    std::istringstream in(Bootstrap());
    for (std::string s; names.size() < 16 && in >> s;) {
      names.push_back(s);
    }
    names.push_back("stun.miwifi.com");
    names.push_back("stun.chat.bilibili.com");
    names.push_back("stun.hitv.com");
  }
  int result = 1;
  base::Executor e;
  e.Run([&] { return Run(e, names, result); });
  return result;
}
