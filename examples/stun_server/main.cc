#include <charconv>
#include <csignal>
#include <iostream>

#include "base/coroutine/coroutine.h"
#include "base/examples/console_logger.h"
#include "p2p/stun/stun.h"

namespace {
volatile std::sig_atomic_t stopping = 0;
void Stop(int) {
  stopping = 1;
}

using namespace p2p;
namespace coro = base::coro;

coro::Task<void> Run(base::Executor& e,
                     std::vector<Address>& endpoints,
                     int& result) {
  auto budget = std::make_shared<PendingBudget>();
  std::vector<std::shared_ptr<coro::Event>> closed_events;
  {
    std::vector<SharedUdpSocket::Ptr> sockets;
    StunServer server;
    for (auto a : endpoints) {
      auto io = SharedUdpSocket::Open(e, a, {}, budget);
      if (!io.ok()) {
        break;
      }
      sockets.push_back(*io);
      closed_events.push_back((*io)->closed_event());
    }
    if (sockets.size() == endpoints.size() && server.Start(sockets).ok()) {
      for (auto a : endpoints) {
        std::cout << "Listening " << a.ToString() << std::endl;
      }
      while (!stopping) {
        co_await e.WaitFor(base::TimeDelta::FromMilliseconds(100));
      }
      result = 0;
    } else {
      std::cerr << "Cannot start STUN endpoints\n";
    }
  }
  for (auto& d : closed_events) {
    co_await *d;
  }
  e.Stop();
}
}  // namespace

int main(int argc, char** argv) {
  base::examples::InstallConsoleLogger(base::LogLevel::Info);
  if (argc != 3 && argc != 5) {
    std::cerr << "stun_server IPv4 port [otherIPv4 otherPort]\n";
    return 2;
  }
  base::IpAddress ip[2];
  uint16_t port[2]{};
  int n = argc / 2;
  for (int i = 0; i < n; i++) {
    if (!ip[i].FromString(argv[1 + 2 * i]) || !ip[i].IsIPv4()) {
      return 2;
    }
    std::string s = argv[2 + 2 * i];
    auto end = s.data() + s.size();
    auto r = std::from_chars(s.data(), end, port[i]);
    if (r.ec != std::errc{} || r.ptr != end || !port[i]) {
      return 2;
    }
  }
  std::vector<Address> endpoints;
  for (int i = 0; i < n; i++) {
    for (int j = 0; j < n; j++) {
      endpoints.emplace_back(ip[i], port[j]);
    }
  }
  std::signal(SIGINT, Stop);
  std::signal(SIGTERM, Stop);
  int result = 1;
  base::Executor e;
  e.Run([&] { return Run(e, endpoints, result); });
  return result;
}
