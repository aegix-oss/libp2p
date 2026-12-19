#include "p2p/nat/nat_collector.h"

#include <algorithm>
#include "base/logging.h"

namespace p2p {
namespace coro = base::coro;

struct NatCollector::Context {
  NatCollectorConfig config;
  base::Executor* executor = nullptr;
  Callback changed;
  std::shared_ptr<PendingBudget> budget;
  NatInfo latest;
  uint64_t generation = 0;
  bool started = false;
  coro::Event stop, done;
  std::shared_ptr<coro::Event> wake;
};

NatCollector::NatCollector(NatCollectorConfig config, base::Executor& executor)
    : context_(std::make_shared<Context>()) {
  context_->config = std::move(config);
  context_->executor = &executor;
}

NatCollector::~NatCollector() {
  Stop();
}

std::shared_ptr<NatCollector> NatCollector::Create(NatCollectorConfig config,
                                                   base::Executor& executor) {
  return std::shared_ptr<NatCollector>(
      new NatCollector(std::move(config), executor));
}

base::Status NatCollector::Start(Callback changed,
                                 std::shared_ptr<PendingBudget> budget) {
  auto& context = *context_;
  if (!context.executor || !context.executor->IsCurrent() || context.started ||
      context.stop.triggered()) {
    return base::FailedPreconditionError("collector not startable");
  }
  auto valid = [](base::IpAddress ip) {
    return ip.IsIPv4() && ip.data()[0] != 0 && ip.data()[0] < 224;
  };
  const auto& c = context.config;
  if (c.stun_servers.empty() || c.stun_servers.size() > 5 ||
      std::none_of(c.local_ips.begin(), c.local_ips.end(), valid) ||
      std::any_of(c.local_ips.begin(), c.local_ips.end(),
                  [&](auto ip) { return ip.IsIPv4() && !valid(ip); }) ||
      std::any_of(c.stun_servers.begin(), c.stun_servers.end(),
                  [&](auto a) { return !valid(a.host()) || !a.port(); })) {
    return base::InvalidArgumentError(
        "invalid IPv4 bind or STUN configuration");
  }
  context.changed = std::move(changed);
  context.budget =
      budget ? std::move(budget) : std::make_shared<PendingBudget>();
  context.started = true;
  context.executor->Spawn(&NatCollector::Collect, context_);
  return {};
}

bool NatCollector::Compatible(base::Executor& e,
                              NetworkId network,
                              const base::IpAddress& ip) const {
  const auto& context = *context_;
  const auto& ips = context.config.local_ips;
  return context.executor == &e && context.started &&
         !context.stop.triggered() && network == context.config.network &&
         std::find(ips.begin(), ips.end(), ip) != ips.end();
}

void NatCollector::Refresh() {
  auto wake = context_->wake;
  if (wake && !wake->triggered()) {
    wake->trigger();
  }
}

void NatCollector::NetworkChanged(NetworkId network) {
  context_->config.network = network;
  ++context_->generation;
  context_->latest = {};
  Refresh();
}

void NatCollector::Stop() {
  auto context = context_;
  if (!context->stop.triggered()) {
    context->stop.trigger();
  }
}

coro::Task<void> NatCollector::async_stop() {
  Stop();
  return Drain(context_);
}

coro::Task<void> NatCollector::Drain(std::shared_ptr<Context> context) {
  if (context->started) {
    co_await context->done;
  }
}

NatInfo NatCollector::Snapshot() const {
  const auto& latest = context_->latest;
  if (base::Clock::Get()->Now() - latest.detected_at >=
      base::TimeDelta::FromSeconds(600)) {
    return {};
  }
  return latest;
}

base::TimeDelta NatCollector::Interval(NatType type, bool extra_complete) {
  bool retry = type == NatType::Unknown ||
               (type == NatType::Symmetric && !extra_complete);
  return base::TimeDelta::FromSeconds(retry ? 10 : 600);
}

coro::Task<void> NatCollector::Collect(std::shared_ptr<Context> context) {
  auto& executor = *context->executor;
  auto& [ips, servers, options, network] = context->config;
  auto& budget = context->budget;
  auto& changed = context->changed;
  auto& latest = context->latest;
  LOGI("NAT collector started: servers={}", servers.size());
  while (!context->stop.triggered()) {
    auto generation = context->generation;
    auto delay = Interval(NatType::Unknown, false);
    for (auto ip : ips) {
      if (!ip.IsIPv4()) {
        continue;
      }
      options.address_family = ip.family();
      auto io = SharedUdpSocket::Open(executor, {ip, 0}, options, budget);
      if (!io.ok()) {
        continue;
      }
      auto closed = (*io)->closed_event();
      auto [result, stopped] = co_await coro::anyOf(
          DetectNatType(*io, servers, network, 100), context->stop.get());
      io->reset();
      co_await *closed;
      if (context->stop.triggered() || generation != context->generation) {
        break;
      }
      if (!result || !result->nat_info.mapped) {
        continue;
      }
      // The probe port belongs to this round. Only the behavior and public
      // IP are comparable between rounds. Traversal binds its own socket.
      auto info = result->nat_info;
      bool notify = !latest.mapped || latest.nat_type() != info.nat_type() ||
                    latest.mapped->host() != info.mapped->host() ||
                    latest.local.host() != info.local.host() ||
                    latest.mapping != info.mapping ||
                    latest.filtering != info.filtering ||
                    latest.allocation.kind != info.allocation.kind;
      latest = info;
      delay =
          Interval(info.nat_type(), result->extra_binding.message.has_value());
      if (changed && notify) {
        changed(info);
      }
      break;
    }
    if (context->stop.triggered() || generation != context->generation) {
      continue;
    }
    context->wake = std::make_shared<coro::Event>();
    co_await coro::anyOf(context->stop.get(), context->wake->get(),
                         executor.WaitFor(delay));
    context->wake.reset();
  }
  changed = {};
  LOGI("NAT collector stopped");
  context->done.trigger();
}

}  // namespace p2p
