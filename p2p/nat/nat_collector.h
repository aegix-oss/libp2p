#pragma once
#include "p2p/nat/nat_detector.h"

namespace p2p {

struct NatCollectorConfig {
  std::vector<base::IpAddress> local_ips;
  std::vector<Address> stun_servers;
  base::SocketOptions socket_options;
  NetworkId network{};
};

// One collector per network and executor. Stop on the owning executor.
class NatCollector {
 public:
  using Callback = std::function<void(const NatInfo&)>;

  ~NatCollector();
  NatCollector(const NatCollector&) = delete;
  NatCollector& operator=(const NatCollector&) = delete;
  static std::shared_ptr<NatCollector> Create(NatCollectorConfig,
                                              base::Executor&);
  base::Status Start(Callback changed = {},
                     std::shared_ptr<PendingBudget> budget = {});
  base::coro::Task<void> async_stop();
  bool Compatible(base::Executor&, NetworkId, const base::IpAddress&) const;

  // Refreshes coalesce while a round is already measuring this network.
  void Refresh();
  void NetworkChanged(NetworkId network);
  void Stop();
  NatInfo Snapshot() const;
  static base::TimeDelta Interval(NatType type, bool extra_complete);

 private:
  NatCollector(NatCollectorConfig, base::Executor&);
  struct Context;
  static base::coro::Task<void> Collect(std::shared_ptr<Context>);
  static base::coro::Task<void> Drain(std::shared_ptr<Context>);
  std::shared_ptr<Context> context_;
};

}  // namespace p2p
