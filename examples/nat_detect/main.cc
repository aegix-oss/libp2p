#include <charconv>
#include <iostream>
#include <random>
#include <sstream>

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

// clang-format off
constexpr const char* kDefaultStunServers[] = {
    "211.159.178.231:8489",
    "stun.225284.xyz",
    "47.115.208.211:11010",
    "stun.miwifi.com",
    "stun.chat.bilibili.com",
};

// clang-format on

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

coro::Task<void> Run(base::Executor& e,
                     std::vector<std::string>& names,
                     int& code) {
  auto dns = base::DnsResolver::Open(e);
  if (!dns.ok()) {
    e.Stop();
    co_return;
  }
  std::vector<Address> targets;
  std::vector<std::string> labels;
  std::mt19937 random(std::random_device{}());
  for (auto& name : names) {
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
    std::shuffle(addresses->begin(), addresses->end(), random);
    auto a = addresses->front();
    if (std::find(targets.begin(), targets.end(), a) != targets.end()) {
      std::cout << name << " duplicate " << a.ToString() << " (skipped)\n";
      continue;
    }
    targets.push_back(a);
    labels.push_back(name);
  }
  auto closed = co_await (*dns)->async_close();
  std::cout << "STUN targets: " << targets.size() << '\n';
  for (size_t i = 0; i < targets.size(); ++i) {
    std::cout << "  [" << i + 1 << "] " << labels[i] << " -> "
              << targets[i].ToString() << '\n';
  }
  std::cout.flush();

  if (!closed.ok() || targets.empty()) {
    e.Stop();
    co_return;
  }
  auto io = SharedUdpSocket::Open(e, {base::IpAddress::Any4(), 0}, {},
                                  std::make_shared<PendingBudget>());
  if (!io.ok()) {
    e.Stop();
    co_return;
  }
  auto closed_event = (*io)->closed_event();
  std::cout << "Primary socket: " << (*io)->local().ToString() << std::endl;
  auto result = co_await DetectNatType(*io, std::move(targets));
  io->reset();
  co_await *closed_event;
  constexpr const char* map[] = {"Unknown", "EIM", "ADM", "APDM"};
  constexpr const char* filter[] = {"Unknown", "EIF", "ADF", "APDF"};
  constexpr const char* kinds[] = {"Unknown",     "Preserving",  "Incremental",
                                   "Decremental", "FixedStride", "Random"};
  for (size_t i = 0; i < result.probe_results.size(); i++) {
    auto& probe = result.probe_results[i];
    auto& v = probe.nat_info;
    std::cout << labels[i] << " (" << probe.target.ToString() << ") ";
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
  std::cout << "mapping=" << map[int(n.mapping)]
            << " filtering=" << filter[int(n.filtering)] << " NAT=" << n.Type()
            << " allocation=" << kinds[int(n.allocation.kind)]
            << " stride=" << n.allocation.stride
            << " allocation_confidence=" << n.allocation.confidence
            << std::endl;
  code = result.valid_target_count ? 0 : 1;
  e.Stop();
}
}  // namespace

int main(int argc, char** argv) {
  base::examples::InstallConsoleLogger(base::LogLevel::Info);
  std::vector<std::string> names(argv + 1, argv + argc);
  if (names.empty()) {
    names.assign(std::begin(kDefaultStunServers),
                 std::end(kDefaultStunServers));
  } else if (names.size() == 1 && names.front() == "--easytier") {
    names.clear();
    std::istringstream in(Bootstrap());
    for (std::string s; names.size() < 16 && in >> s;) {
      names.push_back(s);
    }
    names.push_back("stun.miwifi.com");
    names.push_back(std::random_device{}() % 2 ? "stun.chat.bilibili.com"
                                               : "stun.hitv.com");
  }
  int result = 1;
  base::Executor e;
  e.Run([&] { return Run(e, names, result); });
  return result;
}
