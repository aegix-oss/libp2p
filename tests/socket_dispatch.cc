#include <algorithm>
#include <array>
#include <atomic>
#include <cstdlib>
#include <iostream>
#include <string_view>
#include <type_traits>
#include <vector>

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
    return io.channels_by_pair_.empty() && io.budget_->ids.empty() &&
           !io.budget_->packets && !io.budget_->bytes;
  }
};

}  // namespace p2p

namespace {

using namespace p2p;
using IO = SharedUdpSocket;
using Address = base::SocketAddress;
using Channel = std::unique_ptr<TransportChannel>;

static_assert(std::is_same_v<IO::Subscription, std::shared_ptr<const void>>);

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
  auto channel =
      TransportChannel::Create(io, io->local(), d.peer, ChannelId{777});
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

void CheckRoutes(IO::Ptr io) {
  auto local = io->local();
  base::ReceivedDatagram d{};
  d.info.local_address = local;
  d.peer = Address(local.host(), 8000);
  std::vector<uint64_t> received;
  auto create = [&](Address peer, uint64_t id) {
    auto c = TransportChannel::Create(io, local, peer, ChannelId{id});
    Check(c.ok() && (*c)->id().value == id);
    Check((*c)->StartReceive([&, id](auto) { received.push_back(id); },
                             [](auto) { Check(false); })
              .ok());
    return std::move(*c);
  };
  const auto original = d.peer;
  auto first = create(original, 10);
  Check(!TransportChannel::Create(io, local, original, ChannelId{11}).ok());
  Check(!TransportChannel::Create(io, local, original).ok());
  // A rejected route must leave the requested ID available.
  auto second = create(Address(local.host(), 8001), 11);
  // Grow the route table before delivering and detaching the original route.
  std::vector<Channel> extra;
  for (int i = 0; i < 512; ++i) {
    extra.push_back(create(Address(local.host(), 10000 + i), 100 + i));
  }
  Peer::Dispatch(*io, d);
  d.peer = second->remote_address();
  Peer::Dispatch(*io, d);
  d.peer = original;
  d.info.local_address = Address(local.host(), local.port(), 1);
  Peer::Dispatch(*io, d);
  Check((received == std::vector<uint64_t>{10, 11}));
  d.info.local_address = local;
  first->StopReceive();
  Check(!TransportChannel::Create(io, local, original).ok());
  first.reset();
  Peer::Dispatch(*io, d);
  auto replacement = create(original, 12);
  Peer::Dispatch(*io, d);
  d.peer = second->remote_address();
  Peer::Dispatch(*io, d);
  Check((received == std::vector<uint64_t>{10, 11, 12, 11}));
}

void CheckChannelLifetime(IO::Ptr io) {
  auto local = io->local();
  base::ReceivedDatagram d{};
  d.info.local_address = local;
  d.peer = Address(local.host(), 9901);
  auto target = TransportChannel::Create(io, local, d.peer, ChannelId{42});
  Check(target.ok());
  // Detach the route while its receive callback is running.
  Check((*target)
            ->StartReceive([&](auto) { target->reset(); },
                           [](auto) { Check(false); })
            .ok());
  Peer::Dispatch(*io, d);
  Check(!*target);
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

void Benchmark(IO::Ptr io, int count) {
  std::vector<Channel> channels;
  auto local = io->local();
  base::ReceivedDatagram d{};
  d.info.local_address = local;
  int received = 0;
  auto* clock = base::Clock::Get();
  auto start = clock->Now();
  for (int i = 1; i <= count; ++i) {
    d.peer = Address(local.host(), 9000 + i);
    auto c = TransportChannel::Create(io, local, d.peer,
                                      ChannelId{static_cast<uint64_t>(i)});
    Check(c.ok());
    channels.push_back(std::move(*c));
  }
  auto setup = (clock->Now() - start).ToMicroseconds();
  Check(
      channels.back()
          ->StartReceive([&](auto) { ++received; }, [](auto) { Check(false); })
          .ok());
  const int iterations = std::max(5000, 200000 / count);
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
  std::cout << "distinct channels=" << count << " create_us=" << setup
            << " median_ns=" << times[2] << std::endl;
}

constexpr int kMixedSamples = 7;

template <typename F>
double MedianNanoseconds(int iterations, F operation) {
  auto* clock = base::Clock::Get();
  std::array<double, kMixedSamples> samples;
  for (auto& sample : samples) {
    auto start = clock->Now();
    for (int i = 0; i < iterations; ++i) {
      operation(i);
    }
    sample = (clock->Now() - start).ToMicroseconds() * 1000.0 / iterations;
  }
  std::sort(samples.begin(), samples.end());
  return samples[samples.size() / 2];
}

// Isolate the ownership operations from route lookup and callback execution.
void BenchmarkReferences(IO::Ptr io) {
  auto token = io->RegisterPacketHandler(100, [](auto&) { return false; });
  std::weak_ptr<const void> weak = token;
  auto copy_ns = MedianNanoseconds(500000, [&](int) {
    auto copy = token;
    Check(copy != nullptr);
  });
  auto lock_ns = MedianNanoseconds(500000, [&](int) {
    auto locked = weak.lock();
    Check(locked != nullptr);
  });
  std::cout << "references copy_ns=" << copy_ns << " lock_ns=" << lock_ns
            << std::endl;
}

void BenchmarkMixed(IO::Ptr io, int routes, int handlers, int priority) {
  int inspected = 0;
  int delivered = 0;
  std::vector<IO::Subscription> subscriptions;
  // Register first so every priority-zero handler precedes the matching
  // channel. A positive priority runs the same callbacks without extra lookups.
  for (int i = 0; i < handlers; ++i) {
    subscriptions.push_back(io->RegisterPacketHandler(priority, [&](auto&) {
      ++inspected;
      return false;
    }));
  }

  auto local = io->local();
  std::vector<Channel> channels;
  std::vector<base::ReceivedDatagram> hits(routes);
  for (int i = 0; i < routes; ++i) {
    auto& d = hits[i];
    d.info.local_address = local;
    d.peer = Address(local.host(), 9000 + i);
    auto channel = TransportChannel::Create(io, local, d.peer);
    Check(channel.ok());
    Check((*channel)
              ->StartReceive([&](auto) { ++delivered; },
                             [](auto) { Check(false); })
              .ok());
    channels.push_back(std::move(*channel));
  }
  auto miss = hits.front();
  miss.peer = Address(local.host(), 8999);
  // Warm all routes and clear expired subscriptions from the preceding case.
  for (auto& d : hits) {
    Peer::Dispatch(*io, d);
  }
  const int iterations = 100000 / (1 + handlers / 4);
  for (bool hit : {true, false}) {
    inspected = delivered = 0;
    const int packets = iterations * kMixedSamples;
    double ns = MedianNanoseconds(iterations, [&](int i) {
      // An odd stride visits all routes in each power-of-two working set.
      const auto& d = hit ? hits[(i * 73) & (routes - 1)] : miss;
      Peer::Dispatch(*io, d);
    });
    Check(inspected == packets * handlers);
    Check(delivered == (hit ? packets : 0));
    std::cout << "mixed routes=" << routes << " handlers=" << handlers
              << " priority=" << priority << " hit=" << hit
              << " median_ns=" << ns << std::endl;
  }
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

base::coro::Task<void> CheckAsyncSend(const IO::Ptr& io) {
  base::coro::Event first, second;
  std::array bytes{std::byte{3}};
  int received = 0;
  auto subscription = io->RegisterPacketHandler(10, [&](const auto& d) {
    Check(d.peer == io->local() && d.info.local_address == io->local());
    if (++received == 1) {
      Check(d.payload.size() == 1 && d.payload.front() == bytes.front());
      first.trigger();
    } else {
      Check(received == 2 && d.payload.empty());
      second.trigger();
    }
    return true;
  });
  base::ConstBuffer view = bytes;
  base::Datagram packet{{&view, 1}, io->local()};
  const auto owners = io.use_count();
  auto send = io->async_send(packet);
  Check(io.use_count() == owners);
  auto sent = co_await std::move(send);
  Check(sent.status.ok() && sent.bytes == 1);
  co_await first;

  packet.buffers = {};
  const auto before_batch = io.use_count();
  auto send_batch = io->async_send_batch({&packet, 1});
  Check(io.use_count() == before_batch);
  auto batch = co_await std::move(send_batch);
  Check(batch.status.ok() && batch.packets.size() == 1);
  co_await second;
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
      Benchmark(io, n);
    }
    BenchmarkReferences(io);
    for (int routes : {1, 256}) {
      BenchmarkMixed(io, routes, 0, 0);
      for (int handlers : {1, 8, 32}) {
        BenchmarkMixed(io, routes, handlers, 100);
        BenchmarkMixed(io, routes, handlers, 0);
      }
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
    CheckRoutes(io);
    CheckChannelLifetime(io);
    co_await CheckAsyncSend(io);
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
