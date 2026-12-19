#include "p2p/agent/traversal_task_manager.h"

#include <algorithm>

#include "base/logging.h"
#include "base/random.h"
#include "p2p/core/address.h"

namespace p2p {
namespace coro = base::coro;
namespace {
using Reason = FailureReason;
}  // namespace

TraversalTaskManager::TraversalTaskManager(Config c, base::Executor& e)
    : config(std::move(c)), executor(e), signals(e, config.local_peer_id) {
  budget->channel_bytes = config.max_pending_channel_bytes;
  budget->channel_packets = config.max_pending_channel_datagrams;
  budget->total_bytes = config.max_pending_bytes_total;
  budget->total_packets = config.max_pending_datagrams_total;
  LOGI(
      "TraversalTaskManager constructed: pending_bytes={} pending_datagrams={}",
      budget->total_bytes, budget->total_packets);
}

TraversalTaskManager::~TraversalTaskManager() {
  LOGI("TraversalTaskManager destroyed: remaining_tasks={}", tasks);
}

void TraversalTaskManager::SetCallbacks(Callbacks callbacks) {
  if (!running && !stopping) {
    if (callbacks.send_traversal_message) {
      signals.SetSender(std::move(callbacks.send_traversal_message));
    }
    cb = std::move(callbacks);
  }
}

base::Status TraversalTaskManager::Start() {
  auto& c = config;
  if (!executor.IsCurrent() || running || stopping) {
    LOGI("Agent start rejected: current={} running={} stopping={}",
         executor.IsCurrent(), running, stopping);
    return base::FailedPreconditionError("agent not startable");
  }
  if (c.local_peer_id.empty() || c.local_ips.empty() ||
      c.local_ips.size() > 2 || !c.max_parallel_punches ||
      c.max_parallel_punches > 64 ||
      c.connect_timeout < base::TimeDelta::FromMilliseconds(50) ||
      c.connect_timeout > base::TimeDelta::FromMilliseconds(30000) ||
      c.stun_servers.size() > 5 || (!c.enable_direct && !c.enable_cone) ||
      !signals.HasSender() || !cb.allow_candidate || !cb.on_failed ||
      !cb.on_traversal_succeeded) {
    LOGE("Agent start failed: invalid configuration or missing callbacks");
    return base::InvalidArgumentError(
        "invalid agent configuration or callbacks");
  }
  // A cone-only configuration needs a socket capable of using IPv4 STUN.
  bool has_ipv4 = false;
  for (auto ip : c.local_ips) {
    has_ipv4 |= ip.IsIPv4();
    if (!ValidAddress({ip, 1})) {
      LOGE("Agent start failed: expected a concrete local IP");
      return base::InvalidArgumentError("bind concrete IPs");
    }
  }
  if ((!has_ipv4 && !c.enable_ipv6) ||
      (!c.enable_direct && (!has_ipv4 || c.stun_servers.empty())) ||
      (c.local_ips.size() == 2 && c.local_ips.front() == c.local_ips.back())) {
    LOGE("Agent start failed: no usable path or duplicate bind IP");
    return base::InvalidArgumentError("no usable path or duplicate bind IP");
  }
  for (auto addr : c.stun_servers) {
    if (!ValidAddress(addr) || !addr.host().IsIPv4()) {
      LOGE("Agent start failed: invalid IPv4 STUN server");
      return base::InvalidArgumentError("invalid IPv4 STUN server");
    }
  }
  if (collector) {
    auto ip = std::find_if(c.local_ips.begin(), c.local_ips.end(),
                           [](auto ip) { return ip.IsIPv4(); });
    if (ip == c.local_ips.end() ||
        !collector->Compatible(executor, c.network, *ip)) {
      return base::InvalidArgumentError(
          "shared NAT collector unavailable or incompatible");
    }
  } else if (has_ipv4 && !c.stun_servers.empty()) {
    auto owned = NatCollector::Create(
        {c.local_ips, c.stun_servers, c.socket_options, c.network}, executor);
    auto status = owned->Start(cb.on_nat_changed, budget);
    if (!status.ok()) {
      return status;
    }
    collector = std::move(owned);
    owns_collector = true;
  }
  signals.Start([weak = weak_from_this()](SignalRoute route, PeerId peer,
                                          TraversalMessage m) {
    if (auto owner = weak.lock()) {
      owner->Receive(route, peer, std::move(m));
    }
  });
  running = true;
  if (c.enable_cone && has_ipv4 && !c.stun_servers.empty()) {
    ++tasks;
    executor.Spawn(&TraversalTaskManager::RunServer, shared_from_this());
  }
  LOGI(
      "Agent started: local_ips={} stun_servers={} direct={} cone={} ipv6={} "
      "max_parallel={} timeout_ms={}",
      c.local_ips.size(), c.stun_servers.size(), c.enable_direct, c.enable_cone,
      c.enable_ipv6, c.max_parallel_punches,
      c.connect_timeout.ToMilliseconds());
  return {};
}

base::Status TraversalTaskManager::DetectNat() {
  if (!running || !collector) {
    return base::FailedPreconditionError("NAT detection unavailable");
  }
  collector->Refresh();
  return {};
}

void TraversalTaskManager::NotifyNetworkChanged(NetworkId network) {
  auto manager = shared_from_this();
  if (!manager->running) {
    return;
  }
  auto pending = manager->active;
  manager->config.network = network;
  manager->listeners.Retire();
  if (manager->collector) {
    manager->collector->NetworkChanged(network);
  }
  for (auto& task : pending) {
    task->Fail(FailureReason::kNetworkChanged);
  }
}

NatInfo TraversalTaskManager::GetNatInfo() const {
  return collector ? collector->Snapshot() : NatInfo{};
}

base::StatusOr<TransactionId> TraversalTaskManager::Connect(
    PeerId peer,
    const ConnectOptions& options) {
  if (!running || Find(peer) || Full()) {
    LOGD("Connect rejected: running={} active={}", running, active.size());
    return base::FailedPreconditionError("agent stopped or busy");
  }
  if (peer.empty() || peer == config.local_peer_id ||
      options.direct_candidates.size() > 4) {
    return base::InvalidArgumentError("invalid peer or candidates");
  }
  // Keep the local ID stable even when role arbitration changes the wire ID.
  auto id = GenerateTransactionId();
  if (!id.ok()) {
    LOGE("Transaction ID generation failed: {}", id.status().ToString());
    return id.status();
  }
  SessionToken token;
  auto status = base::FillSecureRandom(token.bytes);
  if (!status.ok()) {
    LOGE("Session initialization failed: {}", status.ToString());
    return status;
  }
  auto task = std::make_shared<TraversalTask>(peer, *id, token, Services());
  task->options = options;
  task->channel_id = options.channel_id;
  Launch(task);
  return *id;
}

void TraversalTaskManager::Cancel(TransactionId id) {
  for (auto task : active) {
    if (task->id == id) {
      task->Fail(FailureReason::kCancelled);
      return;
    }
  }
}

void TraversalTaskManager::NotifySendFailure(TransactionId wire) {
  for (auto task : active) {
    if (task->wire == wire) {
      task->Fail(FailureReason::kSignalingFailed);
      return;
    }
  }
}

Statistics TraversalTaskManager::GetStatistics() const {
  auto result = stats;
  // Finished transactions have already contributed to the stored counters.
  for (const auto& task : active) {
    result.sent_packets += task->sent_packets;
  }
  result.active = active.size();
  return result;
}

// Release the stop barrier only after the last coroutine has released its
// resources.
void TraversalTaskManager::FinishTask() {
  --tasks;
  CheckDrained();
}

// Shutdown may resume the last task inline. Report completion only once.
void TraversalTaskManager::CheckDrained() {
  if (stopping && !tasks && !drained.triggered()) {
    LOGI(
        "Agent stopped: started={} succeeded={} failed={} cancelled={} sent={}",
        stats.started, stats.succeeded, stats.failed, stats.cancelled,
        stats.sent_packets);
    drained.trigger();
  }
}

// Stop admission first. Resume waiters from a snapshot because they may erase
// active tasks.
void TraversalTaskManager::Shutdown() {
  if (stopping) {
    return;
  }
  stopping = true;
  running = false;
  LOGI("Agent stopping: active={} tasks={}", active.size(), tasks);
  auto pending = active;
  for (auto& task : pending) {
    task->Fail(Reason::kStopped);
  }
  listeners.Stop();
  signals.Stop();
  if (owns_collector) {
    collector->Stop();
  }
  CheckDrained();
}

// Keep the manager alive even if the caller has already released the Agent.
coro::Task<void> TraversalTaskManager::Drain(
    std::shared_ptr<TraversalTaskManager> s) {
  s->Shutdown();
  if (s->owns_collector) {
    co_await s->collector->async_stop();
  }
  co_await s->drained;
  s->cb = {};
}

// Allow one active transaction per peer. The small concurrency limit bounds
// this scan.
TraversalTaskManager::Task TraversalTaskManager::Find(PeerId peer) {
  for (auto& task : active) {
    if (task->peer == peer) {
      return task;
    }
  }
  return {};
}

// Entries expire in insertion order. Reject new work instead of evicting live
// replay records.
void TraversalTaskManager::Prune() {
  while (!history.empty() &&
         history.front().expires <= base::Clock::Get()->Now()) {
    history.pop_front();
  }
}

// Reserve a history slot for every active transaction to cover delayed
// duplicates.
bool TraversalTaskManager::Full() {
  Prune();
  return active.size() >= config.max_parallel_punches ||
         history.size() + active.size() >= kMaxHistory;
}

// Register before spawning so the returned local ID can be cancelled
// immediately.
void TraversalTaskManager::Launch(Task task) {
  ++tasks;
  ++stats.started;
  active.push_back(task);
  if (cb.on_traversal_started) {
    cb.on_traversal_started(task->peer, task->id);
  }
  executor.Spawn(&TraversalTaskManager::Run, shared_from_this(), task);
}

TraversalServices TraversalTaskManager::Services() {
  return {config,    executor, cb,     signals,
          listeners, sym_lock, budget, collector.get()};
}

// Resolve retries and simultaneous opens before admitting a new inbound
// request.
void TraversalTaskManager::Select(PeerId peer, TraversalMessage m) {
  auto* offer = std::get_if<NegotiateTraversal>(&m.payload);
  if (!offer || m.request_id != 1 ||
      offer->capabilities.nat < NatType::Unknown ||
      offer->capabilities.nat > NatType::SymmetricEasyDec) {
    return;
  }
  auto task = Find(peer);
  if (task && !task->initiator) {
    if (task->wire == m.transaction_id && task->token == m.session_token) {
      if (!task->live() ||
          std::get<NegotiateTraversal>(task->selection->payload) != *offer) {
        return;
      }
      ++stats.duplicate_requests;
      if (task->reply) {
        signals.Send(PunchSignaling::Response(m, *task->reply));
      }
    } else {
      signals.Send(PunchSignaling::Response(m, TraversalError{Reason::kBusy}));
    }
    return;
  }
  // Only resolve a role collision if both have actually called Connect.
  if (task && (config.local_peer_id.bytes < peer.bytes || task->negotiated ||
               !task->live())) {
    // A delayed copy of the losing offer must not open a second channel
    // after the winning transaction has already left the active list.
    if (m.transaction_id != task->wire &&
        history.size() + active.size() < kMaxHistory) {
      history.push_back(
          {peer, m.transaction_id, base::Clock::Get()->Now() + kLifetime});
    }
    return;
  }
  if (!task && Full()) {
    signals.Send(PunchSignaling::Response(m, TraversalError{Reason::kBusy}));
    return;
  }
  if (!task && std::any_of(active.begin(), active.end(), [&](auto& a) {
        return a->id == m.transaction_id || a->wire == m.transaction_id;
      })) {
    signals.Send(PunchSignaling::Response(m, TraversalError{Reason::kBusy}));
    return;
  }
  auto accept = cb.on_incoming &&
                        AllowedCandidates(cb, peer, offer->candidates) &&
                        running
                    ? cb.on_incoming(peer, *offer)
                    : std::optional<ChannelId>{};
  if (!running) {
    return;
  }
  if (!accept) {
    if (!Full()) {
      history.push_back(
          {peer, m.transaction_id, base::Clock::Get()->Now() + kLifetime});
    }
    signals.Send(
        PunchSignaling::Response(m, TraversalError{Reason::kUnauthorizedPeer}));
    return;
  }
  if (Find(peer) != task || (task && !task->live())) {
    return;
  }
  if (!task) {
    if (Full()) {
      return;
    }
    task = std::make_shared<TraversalTask>(peer, m.transaction_id,
                                           m.session_token, Services());
    task->channel_id = *accept;
  }
  LOGD("Traversal responder selected: tx={} wire_tx={} candidates={}",
       task->id.ToString(), m.transaction_id.ToString(),
       offer->candidates.size());
  task->initiator = false;
  task->wire = m.transaction_id;
  task->token = m.session_token;
  task->selection = std::move(m);
  if (Find(peer)) {
    task->signaling.Interrupt();
  } else {
    Launch(task);
  }
}

// The endpoint has checked the envelope. Reject retired transactions before
// admitting new work or dispatching to a live task.
void TraversalTaskManager::Receive(SignalRoute route,
                                   PeerId peer,
                                   TraversalMessage m) {
  if (!running) {
    return;
  }
  Prune();
  for (auto& h : history) {
    if (h.peer == peer && h.wire == m.transaction_id) {
      return;
    }
  }
  if (route == SignalRoute::Negotiation) {
    Select(peer, std::move(m));
    return;
  }
  if (route == SignalRoute::Unsupported ||
      (route == SignalRoute::Request &&
       (!config.enable_cone || config.stun_servers.empty()) &&
       (m.type == Operation::SendPunchPacketEasySym ||
        m.type == Operation::SendPunchPacketBothEasySym))) {
    signals.Send(
        PunchSignaling::Response(m, TraversalError{Reason::kUnsupported}));
    return;
  }
  auto task = Find(peer);
  if (task && task->Receive(route, std::move(m))) {
    ++stats.duplicate_requests;
  }
}

// Serialize cancellation, timeout and confirmation through one terminal
// decision.
coro::Task<void> TraversalTaskManager::Run(
    std::shared_ptr<TraversalTaskManager> self,
    Task task) {
  auto& s = *self;
  LOGI("Traversal started: tx={} role={} active={} timeout_ms={}",
       task->id.ToString(), task->initiator ? "initiator" : "responder",
       s.active.size(), s.config.connect_timeout.ToMilliseconds());
  co_await task->Run();
  s.stats.sent_packets += task->sent_packets;
  std::erase(s.active, task);
  s.Prune();
  s.history.push_back(
      {task->peer, task->wire, base::Clock::Get()->Now() + kLifetime});
  if (task->published) {
    ++s.stats.succeeded;
  } else if (task->error == Reason::kCancelled ||
             task->error == Reason::kStopped) {
    ++s.stats.cancelled;
  } else {
    ++s.stats.failed;
  }
  co_await task->Finish();
  s.FinishTask();
}

coro::Task<void> TraversalTaskManager::RunServer(
    std::shared_ptr<TraversalTaskManager> self) {
  co_await self->listeners.Run(self->executor);
  self->FinishTask();
}

}  // namespace p2p
