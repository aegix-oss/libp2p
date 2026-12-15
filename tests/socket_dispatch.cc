#include <algorithm>
#include <array>
#include <atomic>
#include <cstdlib>
#include <iostream>
#include <string_view>

#include "base/logging.h"
#include "p2p/core/transport_channel.h"

namespace p2p {

// Measure path validation separately from the native send queue.
struct TransportChannelTestPeer {
  static bool Validate(TransportChannel& channel,
                       std::span<const base::Datagram> batch) {
    return channel.context_->Validate(batch).ok();
  }
};

// Replay borrowed batches without sending packets through the network.
struct SharedUdpSocketTestPeer {
  static void Dispatch(SharedUdpSocket& io, const base::ReceivedDatagram& d) {
    io.DispatchPackets(base::ReceiveBatch({&d, 1}));
  }

  static void Error(SharedUdpSocket& io) {
    io.DispatchError(base::CancelledError("test"));
  }

  static void DispatchPair(SharedUdpSocket& io, base::ReceivedDatagram d) {
    std::array packets{d, d};
    io.DispatchPackets(base::ReceiveBatch(packets));
  }

  static bool Empty(const SharedUdpSocket& io) {
    return io.channels_by_pair_.empty() && io.channel_entries_.empty() &&
           io.budget_->ids.empty() && !io.budget_->packets &&
           !io.budget_->bytes;
  }
};

}  // namespace p2p

namespace {

using namespace p2p;
using IO = SharedUdpSocket;
using Address = base::SocketAddress;
using Channel = std::unique_ptr<TransportChannel>;

void Check(bool ok) {
  if (!ok) {
    std::abort();
  }
}

using Peer = SharedUdpSocketTestPeer;

// Count wrapper diagnostics and the dedicated channel logging scenario.
class SocketLog final : public base::Logger {
 public:
  bool IsEnabled(base::LogLevel level) const noexcept override {
    return level >= base::LogLevel::Info;
  }

  void Log(base::LogLevel level,
           std::string_view,
           int,
           std::string_view,
           std::string_view message) noexcept override {
    if (message.starts_with("TransportChannel") &&
        message.find("id=777") != std::string_view::npos) {
      if (level == base::LogLevel::Info) {
        ++channel_info;
      } else if (level == base::LogLevel::Warning) {
        ++channel_warnings;
      } else if (level == base::LogLevel::Error) {
        ++channel_errors;
      }
      return;
    }
    if (!message.starts_with("SharedUdpSocket")) {
      return;
    }
    if (level == base::LogLevel::Info) {
      ++info;
    } else if (level == base::LogLevel::Warning) {
      ++warnings;
    } else if (level == base::LogLevel::Error) {
      ++errors;
    }
  }

  void Log(base::LogLevel,
           std::string_view,
           std::string_view) noexcept override {}

  std::atomic<int> info{0};
  std::atomic<int> warnings{0};
  std::atomic<int> errors{0};
  std::atomic<int> channel_info{0};
  std::atomic<int> channel_warnings{0};
  std::atomic<int> channel_errors{0};
};

base::coro::Task<void> CheckChannelLogs(IO::Ptr io) {
  base::ReceivedDatagram d{};
  d.info.local_address = io->local();
  d.peer = Address(io->local().host(), 8002);
  ChannelOptions options;
  options.id.value = 777;
  auto channel = TransportChannel::Create(io, io->local(), d.peer, options);
  Check(channel.ok());
  // Fill the early queue and exceed its limit repeatedly.
  for (int i = 0; i < 200; ++i) {
    Peer::Dispatch(*io, d);
  }
  Check((*channel)->StartReceive([](auto) {}, [](auto) {}).ok());
  for (int i = 0; i < 100; ++i) {
    Peer::Dispatch(*io, d);
  }
  (*channel)->StopReceive();
  (*channel)->StopReceive();
  co_await (*channel)->async_close();
  co_await (*channel)->async_close();
  for (int i = 0; i < 100; ++i) {
    Check(!(*channel)->SendBatch({}, [](auto) {}).ok());
  }
}

void CheckSnapshots(IO::Ptr io) {
  base::ReceivedDatagram d{};
  d.info.local_address = io->local();
  d.peer = Address(io->local().host(), 8001);
  std::string calls;
  IO::Subscription added;
  auto removed = io->RegisterPacketHandler(50, [](auto&) {
    Check(false);
    return false;
  });
  auto first = io->RegisterPacketHandler(100, [&](auto&) {
    calls += 'A';
    if (!added) {
      added = io->RegisterPacketHandler(80, [&](auto&) {
        calls += 'B';
        return true;
      });
      removed.reset();
    }
    return false;
  });
  auto last = io->RegisterPacketHandler(0, [&](auto&) {
    calls += 'C';
    return true;
  });
  Peer::DispatchPair(*io, d);
  Check(calls == "ACAB");
}

void CheckOrder(IO::Ptr io) {
  base::ReceivedDatagram d{};
  d.info.local_address = io->local();
  d.peer = Address(io->local().host(), 9001);
  std::string calls;
  auto observe = [&](int priority, char name) {
    return io->RegisterPacketHandler(
        priority,
        [&, name](auto&) {
          calls += name;
          return false;
        },
        [&, name](auto) { calls += name; });
  };
  auto low = observe(-1, 'L');
  auto before = observe(0, 'A');
  auto c = TransportChannel::Create(io, io->local(), d.peer);
  Check(c.ok());
  Check((*c)->StartReceive([&](auto) { calls += 'C'; },
                           [&](auto) { calls += 'E'; })
            .ok());
  auto after = observe(0, 'B');
  auto high = observe(100, 'H');
  Peer::Dispatch(*io, d);
  Check(calls == "HAC");
  calls.clear();
  Peer::Error(*io);
  Check(calls == "HAEBL");
  calls.clear();
  // Replace the matching channel during dispatch. Its replacement is only
  // eligible for the next packet, even if the address pair is reused.
  auto replace = io->RegisterPacketHandler(101, [&](auto&) {
    c->reset();
    auto next = TransportChannel::Create(io, io->local(), d.peer);
    Check(next.ok());
    *c = std::move(*next);
    Check((*c)->StartReceive([&](auto) { calls += 'N'; },
                             [](auto) { Check(false); })
              .ok());
    return false;
  });
  Peer::Dispatch(*io, d);
  Check(calls == "HABL");
  calls.clear();
  replace.reset();
  Peer::Dispatch(*io, d);
  Check(calls == "HABN");
}

void CheckIndexes(IO::Ptr io) {
  auto local = io->local();
  base::ReceivedDatagram d{};
  d.info.local_address = local;
  d.peer = Address(local.host(), 8000);
  uint64_t selected = 0;
  int classifications = 0;
  int delivered = 0;
  auto classifier = std::make_shared<DatagramClassifier>([&](auto&) {
    ++classifications;
    return ChannelId{selected};
  });
  auto create = [&](Address peer, uint64_t id) {
    auto c = TransportChannel::Create(io, local, peer, {{id}, classifier});
    Check(c.ok());
    Check((*c)->StartReceive([&](auto) { ++delivered; },
                             [](auto) { Check(false); })
              .ok());
    return std::move(*c);
  };
  auto first = create(d.peer, 10);
  auto second = create(d.peer, 11);
  auto other = std::make_shared<DatagramClassifier>(*classifier);
  Check(!TransportChannel::Create(io, local, d.peer, {{12}, other}).ok());
  Check(!TransportChannel::Create(io, local, d.peer).ok());
  // Force both hash tables to grow, then use and erase the original nodes.
  std::vector<Channel> extra;
  for (int i = 0; i < 512; ++i) {
    extra.push_back(create(Address(local.host(), 10000 + i), 100 + i));
  }
  Peer::Dispatch(*io, d);
  selected = 100;
  Peer::Dispatch(*io, d);
  Check(classifications == 2 && delivered == 0);
  first.reset();
  selected = 11;
  Peer::Dispatch(*io, d);
  Check(classifications == 3 && delivered == 1);
  d.info.local_address = Address(local.host(), local.port(), 1);
  Peer::Dispatch(*io, d);
  Check(classifications == 3);
  second.reset();
  Check(TransportChannel::Create(io, local, d.peer).ok());
}

void CheckChannelLifetime(IO::Ptr io) {
  auto local = io->local();
  base::ReceivedDatagram d{};
  d.info.local_address = local;
  d.peer = Address(local.host(), 9901);
  auto classifier =
      std::make_shared<DatagramClassifier>([](auto&) { return ChannelId{42}; });
  auto first = TransportChannel::Create(io, local, d.peer, {{41}, classifier});
  auto target = TransportChannel::Create(io, local, d.peer, {{42}, classifier});
  Check(first.ok() && target.ok());
  // Erase the selected list node while its delivery callback is executing.
  Check((*target)
            ->StartReceive([&](auto) { target->reset(); },
                           [](auto) { Check(false); })
            .ok());
  Peer::Dispatch(*io, d);
  Check(!*target);
  first->reset();
  Check(Peer::Empty(*io));

  auto channel = TransportChannel::Create(io, local, d.peer);
  Check(channel.ok());
  std::array<base::Datagram, 2> batch{};
  batch[0].peer = d.peer;
  Check(!TransportChannelTestPeer::Validate(**channel, batch));
  std::array<std::byte, 1> data{};
  d.payload = data;
  for (int i = 0; i < 32; ++i) {
    data[0] = static_cast<std::byte>(i);
    Peer::Dispatch(*io, d);
  }
  int received = 0;
  auto receive = [&](auto packets) {
    auto payload = packets.packets()[0].payload;
    if (++received == 17) {
      channel->reset();
    }
    // The currently delivered payload must survive disposal of the tail.
    Check(payload.size() == 1 &&
          payload[0] == static_cast<std::byte>(received - 1));
  };
  Check((*channel)->StartReceive(receive, [](auto) { Check(false); }).ok());
  Check(received == 17 && Peer::Empty(*io));

  // Restart reception inside the first callback and drain the remaining tail.
  auto next = TransportChannel::Create(io, local, d.peer);
  Check(next.ok());
  Peer::DispatchPair(*io, d);
  int restarted = 0;
  auto restart = [&](auto) {
    (*next)->StopReceive();
    Check((*next)
              ->StartReceive([&](auto) { ++restarted; },
                             [&](auto) { next->reset(); })
              .ok());
  };
  Check((*next)->StartReceive(restart, [](auto) { Check(false); }).ok());
  Check(restarted == 1);
  Peer::Error(*io);
  Check(!*next && Peer::Empty(*io));
}

void Benchmark(IO::Ptr io, int count, bool classified) {
  std::vector<Channel> channels;
  auto local = io->local();
  auto classifier = std::make_shared<DatagramClassifier>(
      [count](auto&) { return ChannelId{static_cast<uint64_t>(count)}; });
  base::ReceivedDatagram d{};
  d.info.local_address = local;
  int received = 0;
  auto* clock = base::Clock::Get();
  auto start = clock->Now();
  for (int i = 1; i <= count; ++i) {
    d.peer = Address(local.host(), classified ? 9000 : 9000 + i);
    ChannelOptions opts;
    opts.id.value = i;
    if (classified) {
      opts.classifier = classifier;
    }
    auto c = TransportChannel::Create(io, local, d.peer, opts);
    Check(c.ok());
    channels.push_back(std::move(*c));
  }
  auto setup = (clock->Now() - start).ToMicroseconds();
  Check(
      channels.back()
          ->StartReceive([&](auto) { ++received; }, [](auto) { Check(false); })
          .ok());
  const int iterations = classified ? 100000 : std::max(5000, 200000 / count);
  std::array<double, 5> times;
  for (auto& t : times) {
    start = clock->Now();
    for (int i = 0; i < iterations; ++i) {
      SharedUdpSocketTestPeer::Dispatch(*io, d);
    }
    t = (clock->Now() - start).ToMicroseconds() * 1000.0 / iterations;
  }
  Check(received == static_cast<int>(times.size()) * iterations);
  std::sort(times.begin(), times.end());
  std::cout << (classified ? "classified" : "distinct") << " channels=" << count
            << " create_us=" << setup << " median_ns=" << times[2] << std::endl;
}

void BenchmarkChannel(IO::Ptr io) {
  auto local = io->local();
  Address peer(local.host(), 9900);
  auto* clock = base::Clock::Get();
  auto c = TransportChannel::Create(io, local, peer);
  Check(c.ok());
  for (int count : {1, 64}) {
    std::vector<base::Datagram> packets(count);
    for (auto& d : packets) {
      d.peer = peer;
    }
    const int rounds = 2000000 / count;
    auto start = clock->Now();
    for (int i = 0; i < rounds; ++i) {
      Check(TransportChannelTestPeer::Validate(**c, packets));
    }
    auto us = (clock->Now() - start).ToMicroseconds();
    std::cout << "validate batch=" << count
              << " ns_per_packet=" << us * 1000.0 / (rounds * count) << '\n';
  }
  c->reset();
  std::array<std::byte, 256> payload{};
  base::ReceivedDatagram d{};
  d.info.local_address = local;
  d.peer = peer;
  d.payload = payload;
  int delivered = 0;
  constexpr int rounds = 2000;
  auto start = clock->Now();
  for (int i = 0; i < rounds; ++i) {
    auto channel = TransportChannel::Create(io, local, peer);
    Check(channel.ok());
    for (int j = 0; j < 64; ++j) {
      Peer::Dispatch(*io, d);
    }
    Check((*channel)
              ->StartReceive([&](auto) { ++delivered; },
                             [](auto) { Check(false); })
              .ok());
  }
  auto us = (clock->Now() - start).ToMicroseconds();
  Check(delivered == rounds * 64);
  std::cout << "early ns_per_packet=" << us * 1000.0 / delivered << '\n';
}

base::coro::Task<void> Run(base::Executor& e, bool benchmark) {
  base::IpAddress ip;
  Check(ip.FromString("127.0.0.1"));
  auto socket = IO::Open(e, {ip, 0}, {}, std::make_shared<PendingBudget>());
  Check(socket.ok());
  auto io = std::move(*socket);
  if (benchmark) {
    BenchmarkChannel(io);
    for (int n : {1, 16, 256, 1024}) {
      Benchmark(io, n, false);
      Benchmark(io, n, true);
    }
  } else {
    // Missing destination metadata should warn once for the entire burst.
    for (int i = 0; i < 100; ++i) {
      Peer::Dispatch(*io, {});
    }
    co_await CheckChannelLogs(io);
    CheckSnapshots(io);
    CheckOrder(io);
    Check(Peer::Empty(*io));
    CheckIndexes(io);
    CheckChannelLifetime(io);
  }
  Check(Peer::Empty(*io));
  auto closed = io->closed_event();
  io.reset();
  co_await *closed;
  e.Stop();
}

}  // namespace

int main(int argc, char** argv) {
  bool benchmark = argc == 2 && std::string_view(argv[1]) == "--benchmark";
  auto log = std::make_shared<SocketLog>();
  if (!benchmark) {
    base::SetLogger(log);
  }
  {
    base::Executor executor;
    executor.Run([&] { return Run(executor, benchmark); });
  }
  if (!benchmark) {
    base::SetLogger(nullptr);
    // Four lifecycle events, one throttled warning and two error broadcasts.
    Check(log->info == 4 && log->warnings == 1 && log->errors == 2);
    // Construct, start, stop, close request, completed close, destruction.
    Check(log->channel_info == 6 && log->channel_warnings == 1 &&
          log->channel_errors == 1);
  }
}
