#include <ctime>
#include <iomanip>
#include <iostream>
#include "base/async_operation.h"
#include "base/executor.h"
#include "base/network_monitor.h"
#include "base/timer.h"
#include "base/udp_socket.h"
#ifdef P2P_BENCHMARK_ASIO
#include "base/executor.h"
#endif
#ifdef _WIN32
#include <windows.h>
#endif

namespace {
double CpuSeconds() {
#ifdef _WIN32
  FILETIME created, exited, kernel, user;
  if (!GetProcessTimes(GetCurrentProcess(), &created, &exited, &kernel,
                       &user)) {
    throw std::runtime_error("GetProcessTimes failed");
  }
  ULARGE_INTEGER k, u;
  k.LowPart = kernel.dwLowDateTime;
  k.HighPart = kernel.dwHighDateTime;
  u.LowPart = user.dwLowDateTime;
  u.HighPart = user.dwHighDateTime;
  return static_cast<double>(k.QuadPart + u.QuadPart) / 10000000.0;
#else
  return static_cast<double>(std::clock()) / CLOCKS_PER_SEC;
#endif
}
template <class F>
void Measure(const std::string& name, size_t operations, F run) {
  auto start = base::Clock::Get()->Now();
  auto cpu = CpuSeconds();
  run();
  cpu = CpuSeconds() - cpu;
  auto wall = static_cast<double>(
                  (base::Clock::Get()->Now() - start).ToMicroseconds()) /
              1e6;
  std::cout << name << ',' << operations << ',' << wall << ',' << cpu << ','
            << cpu * 1e9 / operations << '\n';
}
#ifdef P2P_BENCHMARK_ASIO
void Run(base::Task<void> task, std::shared_ptr<base::Executor> executor) {
  std::exception_ptr failure;
  bool done = false;
  executor->Spawn(std::move(task), [&](std::exception_ptr error) {
    failure = error;
    done = true;
  });
  executor->RunUntilIdle();
  if (failure) {
    std::rethrow_exception(failure);
  }
  if (!done) {
    throw std::runtime_error("Not drained");
  }
}
base::Task<void> Completions(size_t count) {
  auto& executor =
      base::Executor::FromNative(co_await asio::this_coro::executor);
  for (size_t i = 0; i < count; ++i) {
    auto value = co_await base::AsyncOperation<size_t>(
        executor, [i](auto done) { done(i); });
    if (value != i) {
      throw std::runtime_error("Wrong completion");
    }
  }
}
base::Task<void> TimerReuse(size_t count) {
  auto& executor =
      base::Executor::FromNative(co_await asio::this_coro::executor);
  auto timer = executor.CreateTimer();
  for (size_t i = 0; i < count; ++i) {
    if (!(co_await timer->WaitUntil(base::Clock::Get()->Now()))) {
      throw std::runtime_error("Timer wait failed");
    }
  }
  co_await timer->Close();
}
base::Task<void> TimerClose(size_t count) {
  auto& executor =
      base::Executor::FromNative(co_await asio::this_coro::executor);
  for (size_t i = 0; i < count; ++i) {
    auto timer = executor.CreateTimer();
    co_await timer->Close();
    co_await timer->Close();
  }
}
base::Task<void> ReadPacket(base::UdpSocket* socket) {
  auto received = co_await socket->ReceiveBatch({1, 64});
  if (!received || received.value().size() != 1 ||
      received.value()[0].payload.size != 64) {
    throw std::runtime_error("Wrong suspended receive");
  }
}
base::Task<void> UdpWait(size_t count) {
  auto& executor =
      base::Executor::FromNative(co_await asio::this_coro::executor);
  auto bound = co_await base::UdpSocket::Bind(
      base::SocketAddress::Parse("127.0.0.1", 0).value());
  auto socket = std::move(bound).value();
  base::Datagram packet;
  packet.remote_address = socket->LocalAddress().value();
  packet.payload =
      base::DatagramBuffer::Copy(std::vector<std::byte>(64, std::byte{42}));
  for (size_t i = 0; i < count; ++i) {
    auto reading = executor.Spawn(ReadPacket(socket.get()),
                                  asio::experimental::use_promise);
    // Startup precedes this continuation: every receive reaches async_wait.
    co_await base::AsyncOperation<bool>(executor,
                                        [](auto done) { done(true); });
    if ((co_await socket->SendBatch({packet})).error) {
      throw std::runtime_error("Suspended loopback failed");
    }
    co_await reading(asio::use_awaitable);
  }
  co_await socket->CloseAsync();
}
base::Task<void> Loopback(size_t rounds, size_t batch_size) {
  auto& executor =
      base::Executor::FromNative(co_await asio::this_coro::executor);
  auto bound = co_await base::UdpSocket::Bind(
      base::SocketAddress::Parse("127.0.0.1", 0).value());
  if (!bound) {
    throw std::runtime_error(bound.error().message);
  }
  auto socket = std::move(bound).value();
  base::Datagram packet;
  packet.remote_address = socket->LocalAddress().value();
  packet.payload =
      base::DatagramBuffer::Copy(std::vector<std::byte>(64, std::byte{42}));
  for (size_t i = 0; i < rounds; ++i) {
    auto sent =
        co_await socket->SendBatch(base::DatagramBatch(batch_size, packet));
    if (sent.error) {
      throw std::runtime_error(sent.error->message);
    }
    size_t received = 0;
    while (received < batch_size) {
      auto batch =
          co_await socket->ReceiveBatch({batch_size - received, 256 * 1024});
      if (!batch) {
        throw std::runtime_error(batch.error().message);
      }
      for (const auto& item : batch.value()) {
        if (item.payload.size != 64 ||
            item.payload.bytes().value()[0] != std::byte{42}) {
          throw std::runtime_error("Wrong payload");
        }
      }
      received += batch.value().size();
    }
  }
  co_await socket->CloseAsync();
}
base::Task<void> Watch(base::NetworkSnapshot previous) {
  auto& executor =
      base::Executor::FromNative(co_await asio::this_coro::executor);
  auto result =
      co_await base::NetworkMonitor::WaitForChange(std::move(previous));
  if (!result && result.error().code != base::ErrorCode::Cancelled) {
    throw std::runtime_error(result.error().message);
  }
}
base::Task<void> IdleMonitors() {
  auto& executor =
      base::Executor::FromNative(co_await asio::this_coro::executor);
  auto snapshot = co_await base::NetworkMonitor::Snapshot();
  if (!snapshot) {
    throw std::runtime_error(snapshot.error().message);
  }
  std::vector<
      asio::experimental::promise<void(std::exception_ptr), base::AsioExecutor>>
      watchers;
  for (int i = 0; i < 32; ++i) {
    watchers.push_back(executor.Spawn(Watch(snapshot.value()),
                                      asio::experimental::use_promise));
  }
  auto timer = executor.CreateTimer();
  auto wait = co_await timer->WaitUntil(base::Clock::Get()->Now() +
                                        base::TimeDelta::FromSeconds(4));
  if (!wait) {
    throw std::runtime_error(wait.error().message);
  }
  for (auto& watcher : watchers) {
    watcher.cancel();
  }
  for (auto& watcher : watchers) {
    co_await watcher(asio::use_awaitable);
  }
  co_await timer->Close();
}
#endif
}  // namespace
int main(int argc, char** argv) {
  try {
    std::cout
        << std::fixed << std::setprecision(6)
        << "case,operations,wall_seconds,cpu_seconds,cpu_ns_per_operation\n";
#ifdef P2P_BENCHMARK_ASIO
    if (argc == 2 && std::string_view(argv[1]) == "--asio-lifecycle") {
      auto executor = std::make_shared<base::Executor>();
      Measure("timer_reuse", 300000,
              [&] { Run(TimerReuse(300000), executor); });
      Measure("timer_create_close_twice", 300000,
              [&] { Run(TimerClose(300000), executor); });
      Measure("udp_suspended_receive", 50000,
              [&] { Run(UdpWait(50000), executor); });
      return 0;
    }
#endif
    for (size_t size : {0u, 64u, 1200u, 4096u}) {
      std::vector<std::byte> bytes(size, std::byte{42});
      Measure("buffer_" + std::to_string(size), 2000000, [&] {
        size_t total = 0;
        for (size_t i = 0; i < 2000000; ++i) {
          auto copy = base::DatagramBuffer::Copy(bytes);
          total += copy.bytes().value().size();
        }
        if (total != bytes.size() * 2000000) {
          throw std::runtime_error("Wrong copy");
        }
      });
    }
#ifdef P2P_BENCHMARK_ASIO
    auto executor = std::make_shared<base::Executor>();
    Measure("completions", 1000000,
            [&] { Run(Completions(1000000), executor); });
    for (size_t batch : {1u, 32u}) {
      Measure("udp_batch_" + std::to_string(batch), 64000,
              [&] { Run(Loopback(64000 / batch, batch), executor); });
    }
    Measure("idle_monitors_32", 32, [&] { Run(IdleMonitors(), executor); });
#endif
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
