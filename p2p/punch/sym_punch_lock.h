#pragma once
#include <memory>
#include <utility>
#include "base/coroutine/coroutine.h"

namespace p2p {
// Executor-confined. Each release wakes only waiters on that generation.
// Awaiting a shared Event is cancellable by the enclosing traversal group.
class SymPunchLock {
 public:
  SymPunchLock() = default;
  SymPunchLock(const SymPunchLock&) = delete;
  SymPunchLock& operator=(const SymPunchLock&) = delete;
  class Guard {
   public:
    Guard(const Guard&) = delete;
    ~Guard() {
      auto released = std::exchange(lock_.held_, {});
      released->trigger();
    }

   private:
    friend class SymPunchLock;
    explicit Guard(SymPunchLock& lock) : lock_(lock) {}
    SymPunchLock& lock_;
  };
  using Lease = std::unique_ptr<Guard>;
  Lease TryLock() {
    if (held_) {
      return {};
    }
    held_ = std::make_shared<base::coro::Event>();
    return Lease(new Guard(*this));
  }
  base::coro::Task<Lease> Lock() {
    while (auto released = held_) {
      co_await *released;
    }
    co_return TryLock();
  }

 private:
  std::shared_ptr<base::coro::Event> held_;
};
}  // namespace p2p
