#pragma once
#include "p2p/punch/punch_context.h"

namespace p2p {

// The listener pool owns the cache reference. An active attempt keeps a
// separate reference while using the socket. Published channels own the IO
// directly.
struct PunchListener {
  enum class State { Pending, Active, Retiring };

  SharedUdpSocket::Ptr io;
  Address mapped;
  std::optional<base::Timestamp> mapping_expires;
  State state = State::Pending;
  base::Timestamp selected = base::Timestamp::Zero();
  base::Timestamp activity = base::Timestamp::Zero();

  bool Reusable(base::IpAddress ip, base::Timestamp now) const;
};

class PunchListenerPool {
 public:
  base::coro::Task<void> Run(base::Executor&);
  void Retire();
  void Stop();
  bool Full(bool force_new, bool prefer_mapping) const;
  base::coro::Task<FailureReason> Acquire(PunchContext&,
                                          bool force_new,
                                          bool prefer_mapping,
                                          std::shared_ptr<PunchListener>&,
                                          unsigned round = 0);
  void Detach(const std::shared_ptr<PunchListener>& listener);

 private:
  base::coro::Task<void> CollectExpired();
  static constexpr size_t kCapacity = 16;
  std::vector<std::shared_ptr<PunchListener>> listeners_;
  // Only installed while the cache is empty. A new listener wakes Run once.
  std::shared_ptr<base::coro::Event> first_listener_;
  base::coro::Event stopped_;
};

}  // namespace p2p
