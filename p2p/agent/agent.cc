#include "p2p/agent/agent.h"

#include "base/logging.h"
#include "p2p/agent/traversal_task_manager.h"

namespace p2p {
namespace coro = base::coro;

Agent::Agent(std::shared_ptr<TraversalTaskManager> s) : manager_(std::move(s)) {
  LOGI("Agent constructed");
}

Agent::~Agent() {
  LOGI("Agent destroying: pending_tasks={}", manager_->tasks);
  manager_->Shutdown();
}

std::unique_ptr<Agent> Agent::Create(Config c, base::Executor& e) {
  return std::unique_ptr<Agent>(
      new Agent(std::make_shared<TraversalTaskManager>(std::move(c), e)));
}

std::unique_ptr<Agent> Agent::Create(Config c,
                                     base::Executor& e,
                                     std::shared_ptr<NatCollector> collector) {
  auto agent = Create(std::move(c), e);
  agent->manager_->collector = std::move(collector);
  return agent;
}

Signalling& Agent::signalling() {
  return manager_->signals;
}

void Agent::SetCallbacks(Callbacks callbacks) {
  manager_->SetCallbacks(std::move(callbacks));
}

base::Status Agent::Start() {
  return manager_->Start();
}

base::Status Agent::DetectNat() {
  return manager_->DetectNat();
}

void Agent::NotifyNetworkChanged(NetworkId network) {
  manager_->NotifyNetworkChanged(network);
}

NatInfo Agent::GetNatInfo() const {
  return manager_->GetNatInfo();
}

base::StatusOr<TransactionId> Agent::Connect(PeerId peer,
                                             const ConnectOptions& options) {
  return manager_->Connect(peer, options);
}

void Agent::Cancel(TransactionId id) {
  manager_->Cancel(id);
}

void Agent::NotifySendFailure(TransactionId wire) {
  manager_->NotifySendFailure(wire);
}

Statistics Agent::GetStatistics() const {
  return manager_->GetStatistics();
}

void Agent::HandleTraversalMessage(PeerId peer, TraversalMessage m) {
  signalling().Receive(peer, std::move(m));
}

coro::Task<void> Agent::async_stop() {
  return TraversalTaskManager::Drain(manager_);
}

}  // namespace p2p
