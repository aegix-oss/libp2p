#include <charconv>
#include <csignal>
#include <iostream>
#include <string_view>

#include "base/coroutine/coroutine.h"
#include "base/examples/console_logger.h"
#include "p2p/stun/stun_server.h"

namespace {
volatile std::sig_atomic_t stopping = 0;
void Stop(int) {
  stopping = 1;
}

using namespace p2p;
namespace coro = base::coro;

struct Config {
  std::vector<Address> local;
  std::vector<Address> advertised;
  StunServerOptions options;
  uint32_t stats_seconds = 0;
};

template <class T>
bool Number(std::string_view text, T& value) {
  auto end = text.data() + text.size();
  auto r = std::from_chars(text.data(), end, value);
  return r.ec == std::errc{} && r.ptr == end;
}

// Accept IP and port as separate arguments so IPv6 needs no brackets.
bool Addresses(std::span<char*> args, std::vector<Address>& out) {
  if (args.size() != 2 && args.size() != 4) {
    return false;
  }
  for (size_t i = 0; i < args.size(); i += 2) {
    base::IpAddress ip;
    if (!ip.FromString(args[i])) {
      return false;
    }
    for (size_t j = 1; j < args.size(); j += 2) {
      uint16_t port;
      if (!Number(args[j], port) || !port) {
        return false;
      }
      out.emplace_back(ip, port);
    }
  }
  return true;
}

bool Parse(std::span<char*> args, Config& cfg) {
  auto& opt = cfg.options;
  opt.max_requests_per_second = 1000;
  opt.max_requests_per_ip = 50;
  const size_t n =
      args.size() >= 4 && !std::string_view(args[2]).starts_with("--") ? 4 : 2;
  if (args.size() < n || !Addresses(args.first(n), cfg.local)) {
    return false;
  }
  for (size_t i = n; i < args.size(); ++i) {
    std::string_view arg(args[i]);
    if (arg == "--advertise") {
      if (!cfg.advertised.empty() || args.size() - i - 1 < n ||
          !Addresses(args.subspan(i + 1, n), cfg.advertised)) {
        return false;
      }
      i += n;
    } else if (arg == "--fingerprint") {
      opt.enable_fingerprint = true;
    } else {
      auto sep = arg.find('=');
      if (sep == arg.npos) {
        return false;
      }
      auto key = arg.substr(0, sep);
      auto value = arg.substr(sep + 1);
      if (key == "--software") {
        opt.software = value;
      } else if (key == "--max-rps") {
        if (!Number(value, opt.max_requests_per_second)) {
          return false;
        }
      } else if (key == "--per-ip-rps") {
        if (!Number(value, opt.max_requests_per_ip)) {
          return false;
        }
      } else if (key == "--stats-seconds") {
        if (!Number(value, cfg.stats_seconds)) {
          return false;
        }
      } else if (key == "--max-request-bytes") {
        if (!Number(value, opt.max_request_bytes)) {
          return false;
        }
      } else if (key == "--max-response-bytes") {
        if (!Number(value, opt.max_response_bytes)) {
          return false;
        }
      } else {
        return false;
      }
    }
  }
  return true;
}

void Print(const StunServerStats& s) {
  std::cout << "requests=" << s.received_requests
            << " sent=" << s.sent_responses << " binding=" << s.binding_requests
            << " change_ip=" << s.change_ip_requests
            << " change_port=" << s.change_port_requests
            << " change_both=" << s.change_both_requests
            << " malformed=" << s.malformed_packets
            << " unsupported=" << s.unsupported_requests
            << " error_responses=" << s.error_responses
            << " send_failures=" << s.send_failures
            << " rate_limited=" << s.rate_limited
            << " oversized=" << s.oversized_packets << std::endl;
}

coro::Task<void> Run(base::Executor& e, const Config& cfg, int& result) {
  auto budget = std::make_shared<PendingBudget>();
  std::vector<std::shared_ptr<coro::Event>> closed_events;
  StunServer server;
  {
    std::vector<StunServerSocketConfig> configs;
    for (auto a : cfg.local) {
      base::SocketOptions socket_options;
      socket_options.address_family = a.host().family();
      auto io = SharedUdpSocket::Open(e, a, socket_options, budget);
      if (!io.ok()) {
        std::cerr << io.status().ToString() << '\n';
        break;
      }
      auto external =
          cfg.advertised.empty() ? a : cfg.advertised[configs.size()];
      configs.push_back({*io, external});
      closed_events.push_back((*io)->closed_event());
    }
    if (configs.size() == cfg.local.size()) {
      auto status = server.Start(std::move(configs), cfg.options);
      if (status.ok()) {
        for (size_t i = 0; i < cfg.local.size(); ++i) {
          std::cout << "Listening " << cfg.local[i].ToString();
          if (!cfg.advertised.empty()) {
            std::cout << " advertised=" << cfg.advertised[i].ToString();
          }
          std::cout << std::endl;
        }
        uint64_t ticks = 0;
        while (!stopping) {
          co_await e.WaitFor(base::TimeDelta::FromMilliseconds(100));
          if (cfg.stats_seconds && ++ticks >= 10ull * cfg.stats_seconds) {
            Print(server.stats());
            ticks = 0;
          }
        }
        server.Stop();
        result = 0;
      } else {
        std::cerr << status.ToString() << '\n';
      }
    }
  }
  for (auto& d : closed_events) {
    co_await *d;
  }
  if (!result) {
    Print(server.stats());
  }
  e.Stop();
}
}  // namespace

int main(int argc, char** argv) {
  base::examples::InstallConsoleLogger(base::LogLevel::Info);
  Config cfg;
  const bool help = argc == 2 && std::string_view(argv[1]) == "--help";
  if (help || !Parse({argv + 1, static_cast<size_t>(argc - 1)}, cfg)) {
    std::cerr
        << "stun_server IP port [otherIP otherPort] [options]\n"
           "  --advertise IP port [otherIP otherPort] (same shape as bind)\n"
           "  --software=name --fingerprint --stats-seconds=0\n"
           "  --max-rps=1000 --per-ip-rps=50 (0 disables a limit)\n"
           "  --max-request-bytes=1200 --max-response-bytes=1200\n";
    return help ? 0 : 2;
  }
  std::signal(SIGINT, Stop);
  std::signal(SIGTERM, Stop);
  int result = 1;
  base::Executor e;
  e.Run([&] { return Run(e, cfg, result); });
  return result;
}
