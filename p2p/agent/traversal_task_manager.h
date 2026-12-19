#pragma once
#include <deque>

#include "p2p/agent/agent.h"
#include "p2p/agent/traversal_task.h"
#include "p2p/nat/nat_collector.h"
#include "p2p/punch/punch_connector.h"
#include "p2p/punch/punch_context.h"

namespace p2p {

// Keep only replay metadata so history cannot retain sockets, channels or
// callbacks.
struct TraversalHistory {
  PeerId peer;
  TransactionId wire;
  base::Timestamp expires;
};

// Coroutines retain the manager until all unpublished sockets have closed.
// Delivered channels and confirmation handlers do not retain the manager.
class TraversalTaskManager final
    : public std::enable_shared_from_this<TraversalTaskManager> {
 public:
  TraversalTaskManager(Config, base::Executor&);
  ~TraversalTaskManager();

 private:
  friend class Agent;
  void SetCallbacks(Callbacks);
  base::Status Start();
  base::Status DetectNat();
  void NotifyNetworkChanged(NetworkId);
  NatInfo GetNatInfo() const;
  base::StatusOr<TransactionId> Connect(PeerId, const ConnectOptions&);
  void Cancel(TransactionId);
  void NotifySendFailure(TransactionId);
  Statistics GetStatistics() const;
  static constexpr size_t kMaxHistory = 512;
  static constexpr auto kLifetime = base::TimeDelta::FromMilliseconds(30000);
  using Task = std::shared_ptr<TraversalTask>;
  void FinishTask();
  void CheckDrained();
  void Shutdown();
  static base::coro::Task<void> Drain(std::shared_ptr<TraversalTaskManager>);
  Task Find(PeerId);
  void Prune();
  bool Full();
  void Launch(Task);
  TraversalServices Services();
  void Select(PeerId, TraversalMessage);
  void Receive(SignalRoute, PeerId, TraversalMessage);
  static base::coro::Task<void> Run(std::shared_ptr<TraversalTaskManager>,
                                    Task);

  static base::coro::Task<void> RunServer(
      std::shared_ptr<TraversalTaskManager>);

 private:
  PunchListenerPool listeners;
  SymPunchLock sym_lock;
  Config config;
  base::Executor& executor;
  Callbacks cb;
  Statistics stats;
  Signalling signals;
  std::shared_ptr<NatCollector> collector;
  bool owns_collector = false;
  std::shared_ptr<PendingBudget> budget = std::make_shared<PendingBudget>();
  bool running = false;
  bool stopping = false;
  // Count draining tasks and diagnostic NAT checks separately from cancellable
  // connections.
  size_t tasks = 0;
  base::coro::Event drained;
  std::vector<Task> active;
  std::deque<TraversalHistory> history;
};

}  // namespace p2p
