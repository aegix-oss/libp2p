#include "p2p/punch/punch_listener.h"
#include "p2p/punch/punch_mapping.h"

#include "base/logging.h"
#include "p2p/core/address.h"

namespace p2p {
namespace coro = base::coro;

bool PunchListener::Reusable(base::IpAddress ip, base::Timestamp now) const {
  return (!mapping_expires || now < *mapping_expires) &&
         state == State::Active && io->local().host() == ip &&
         (now - selected < base::TimeDelta::FromSeconds(30) ||
          now - activity < base::TimeDelta::FromSeconds(40));
}

using Reason = FailureReason;
void PunchListenerPool::Detach(const std::shared_ptr<PunchListener>& listener) {
  std::erase(listeners_, listener);
}
bool PunchListenerPool::Full(bool force_new, bool prefer_mapping) const {
  if (listeners_.size() < kCapacity) {
    return false;
  }
  auto now = base::Clock::Get()->Now();
  return force_new ||
         std::none_of(listeners_.begin(), listeners_.end(),
                      [now, prefer_mapping](const auto& entry) {
                        return (prefer_mapping || !entry->mapping_expires) &&
                               entry->Reusable(entry->io->local().host(), now);
                      });
}

coro::Task<void> PunchListenerPool::Run(base::Executor& executor) {
  LOGI("Punch listener pool started");
  while (!stopped_.triggered()) {
    if (listeners_.empty()) {
      // No cache means no expiration deadline. Wait without a periodic timer.
      first_listener_ = std::make_shared<coro::Event>();
      co_await coro::anyOf(stopped_.get(), first_listener_->get());
      first_listener_.reset();
      continue;
    }
    co_await coro::anyOf(stopped_.get(),
                         executor.WaitFor(base::TimeDelta::FromSeconds(5)));
    co_await CollectExpired();
  }
  // Stop retires every listener, including those added before Run started.
  if (!listeners_.empty()) {
    co_await CollectExpired();
  }
  LOGI("Punch listener pool stopped");
}

void PunchListenerPool::Retire() {
  for (auto& listener : listeners_) {
    listener->state = PunchListener::State::Retiring;
  }
}

void PunchListenerPool::Stop() {
  Retire();
  stopped_.trigger();
}

coro::Task<void> PunchListenerPool::CollectExpired() {
  auto now = base::Clock::Get()->Now();
  std::vector<std::shared_ptr<coro::Event>> closing;
  // Drop all cache references before suspending. Active tasks and channels
  // own their own references and must never block agent shutdown.
  std::erase_if(listeners_, [&](auto& listener) {
    if (listener->state == PunchListener::State::Pending &&
        listener.use_count() > 1) {
      return false;
    }
    if (listener->Reusable(listener->io->local().host(), now)) {
      return false;
    }
    if (listener.use_count() == 1 && listener->io.use_count() == 1) {
      closing.push_back(listener->io->closed_event());
    }
    return true;
  });
  for (auto& closed : closing) {
    co_await *closed;
  }
}

coro::Task<Reason> PunchListenerPool::Acquire(
    PunchContext& punch,
    bool force_new,
    bool prefer_mapping,
    std::shared_ptr<PunchListener>& listener,
    unsigned round) {
  auto now = base::Clock::Get()->Now();
  listener.reset();
  for (auto& cached : listeners_) {
    if (force_new || !cached->Reusable(punch.ip, now)) {
      continue;
    }
    if (cached->mapping_expires) {
      if (!prefer_mapping) {
        continue;
      }
      listener = cached;
      break;
    }
    if (!listener) {
      listener = cached;
    }
  }
  if (!listener) {
    if (listeners_.size() >= kCapacity) {
      co_return Reason::kBusy;
    }
    auto options = punch.core.options;
    options.address_family = punch.ip.family();
    auto io = SharedUdpSocket::Open(punch.core.executor, {punch.ip, 0}, options,
                                    punch.core.budget);
    if (!io.ok()) {
      co_return Reason::kSocketError;
    }
    listener = std::make_shared<PunchListener>();
    listener->io = std::move(*io);
    listeners_.push_back(listener);
    // Keep the event alive even if Run resumes inline and drops its copy.
    if (auto wake = first_listener_; wake && !wake->triggered()) {
      wake->trigger();
    }
    auto mapped = co_await ResolveMapping(
        punch, listener->io, round, prefer_mapping, &listener->mapping_expires);
    if (!mapped || listener->state == PunchListener::State::Retiring ||
        !punch.core.running()) {
      listener->state = PunchListener::State::Retiring;
      Detach(listener);
      co_return mapped ? Reason::kCancelled : Reason::kInvalidCandidate;
    }
    listener->mapped = *mapped;
    listener->activity = base::Clock::Get()->Now();
    listener->state = PunchListener::State::Active;
  }
  listener->selected = base::Clock::Get()->Now();
  co_return Reason::kNone;
}

}  // namespace p2p
