#include "p2p/agent/traversal_task.h"

#include <algorithm>

#include "base/logging.h"
#include "p2p/core/address.h"
#include "p2p/direct/direct_connector.h"
#include "p2p/punch/punch_policy.h"

namespace p2p {
namespace coro = base::coro;
namespace {
using Op = Operation;
using StateName = TraversalState;
using Reason = FailureReason;
}  // namespace

// Diagnostics only. Unknown values can arrive through external signaling.
static const char* FailureName(Reason reason) {
  switch (reason) {
    case Reason::kNone:
      return "None";
    case Reason::kUnauthorizedPeer:
      return "UnauthorizedPeer";
    case Reason::kInvalidCandidate:
      return "InvalidCandidate";
    case Reason::kNetworkChanged:
      return "NetworkChanged";
    case Reason::kProbeBudgetExhausted:
      return "ProbeBudgetExhausted";
    case Reason::kPathValidationFailed:
      return "PathValidationFailed";
    case Reason::kCancelled:
      return "Cancelled";
    case Reason::kTimeout:
      return "Timeout";
    case Reason::kBusy:
      return "Busy";
    case Reason::kUnsupported:
      return "Unsupported";
    case Reason::kSignalingFailed:
      return "SignalingFailed";
    case Reason::kSocketError:
      return "SocketError";
    case Reason::kStopped:
      return "Stopped";
  }
  return "Unknown";
}

// Each phase is entered once. Recheck liveness after user code because
// a callback can synchronously cancel the transaction.
bool TraversalTask::Transition(StateName n) {
  if (services.cb.on_state_changed) {
    services.cb.on_state_changed(id, n);
  }
  return live();
}

// Validate count, unique pair IDs and application permissions before probing
// any candidate.
bool AllowedCandidates(const Callbacks& cb,
                       PeerId peer,
                       const std::vector<Candidate>& list) {
  if (list.size() > 2) {
    return false;
  }
  unsigned mask = 0;
  for (auto& c : list) {
    if ((c.pair_id != 1 && c.pair_id != 3) || !ValidAddress(c.address) ||
        c.type != CandidateType::Host || (mask & (1u << c.pair_id)) ||
        !cb.allow_candidate(peer, c.address)) {
      return false;
    }
    mask |= 1u << c.pair_id;
  }
  return true;
}

bool TraversalTask::Receive(SignalRoute route, TraversalMessage m) {
  if (!live() || m.transaction_id != wire || m.session_token != token) {
    return false;
  }
  if (route == SignalRoute::Response) {
    signaling.Deliver(std::move(m));
  } else if (route == SignalRoute::Request && negotiated &&
             decision.active_peer == peer &&
             decision.method != PunchMethod::None) {
    return connector.HandleMessage(signaling, decision, std::move(m));
  }
  return false;
}

// Freeze the capabilities once. Recompute the remote decision in wire order
// so a forged response cannot reverse the authorized roles.
coro::Task<void> TraversalTask::Negotiate() {
  auto bind = [&] {
    signaling.Bind(services.config.local_peer_id, peer, wire, token,
                   [this](TraversalMessage message) {
                     services.signals.Send(std::move(message));
                   });
  };
  bind();
  if (initiator) {
    co_await SendOffer();
    if (initiator || !live()) {
      co_return;
    }
    // The peer won simultaneous open. Rebind before replying on its wire ID.
    bind();
  }
  AnswerOffer();
}

coro::Task<void> TraversalTask::SendOffer() {
  // A hint predicts the outbound method only. Never grant a capability
  // or send a probe before checking the peer's authenticated snapshot.
  std::optional<PunchMethod> predicted;
  if (options.remote_nat &&
      base::Clock::Get()->Now() - start < options.validity) {
    predicted =
        PunchPolicy::Method(capabilities.nat, options.remote_nat->nat_type(),
                            capabilities.single_sym);
  }
  NegotiateTraversal offer;
  offer.capabilities = capabilities;
  for (auto& pair : candidate_pairs) {
    offer.candidates.push_back(pair.local);
  }
  auto result = co_await signaling.async_request(
      services.executor, Op::NegotiateTraversal, std::move(offer), deadline);
  // A simultaneous inbound offer may have replaced the wire identity.
  if (!initiator || !live()) {
    co_return;
  }
  if (auto error = std::get_if<TraversalError>(&result)) {
    Fail(error->reason);
    co_return;
  }
  auto* reply = std::get_if<TraversalNegotiated>(&result);
  if (!reply || reply->capabilities.nat < NatType::Unknown ||
      reply->capabilities.nat > NatType::SymmetricEasyDec ||
      !AllowedCandidates(services.cb, peer, reply->listeners) ||
      (reply->listeners.empty() &&
       reply->decision.method == PunchMethod::None) ||
      reply->decision != PunchPolicy::Select(services.config.local_peer_id,
                                             capabilities, peer,
                                             reply->capabilities)) {
    Fail(Reason::kInvalidCandidate);
    co_return;
  }
  remote_nat = reply->capabilities.nat;
  decision = reply->decision;
  if (predicted && base::Clock::Get()->Now() - start < options.validity &&
      *predicted != PunchPolicy::Method(capabilities.nat, remote_nat,
                                        capabilities.single_sym)) {
    LOGD("Negotiated NAT changed outbound method: tx={}", id.ToString());
  }
  for (auto& remote : reply->listeners) {
    auto* pair = FindPair(remote.pair_id);
    if (!pair ||
        pair->local.address.host().family() != remote.address.host().family() ||
        pair->local.type != remote.type) {
      Fail(Reason::kInvalidCandidate);
      co_return;
    }
  }
  for (auto& remote : reply->listeners) {
    auto* pair = FindPair(remote.pair_id);
    if (!pair->check.Start(remote.address).ok()) {
      Fail(Reason::kSocketError);
      co_return;
    }
    pair->remote = remote;
    pair->enabled = true;
  }
  // The pool admits at most two host addresses. Avoid the scratch
  // allocation of a general stable partition for this two-element case.
  const auto& hints = options.direct_candidates;
  if (!hints.empty() && candidate_pairs.size() == 2 &&
      base::Clock::Get()->Now() - start < options.validity) {
    auto preferred = [&](const detail::CandidatePair& pair) {
      return pair.enabled && std::find(hints.begin(), hints.end(),
                                       pair.remote.address) != hints.end();
    };
    auto& first = candidate_pairs.front();
    auto& second = candidate_pairs.back();
    if (!preferred(first) && preferred(second)) {
      std::swap(first, second);
    }
  }
  negotiated = true;
}

void TraversalTask::AnswerOffer() {
  TraversalNegotiated reply;
  auto& req = std::get<NegotiateTraversal>(selection->payload);
  remote_nat = req.capabilities.nat;
  reply.capabilities = capabilities;
  reply.decision = decision = PunchPolicy::Select(
      peer, req.capabilities, services.config.local_peer_id, capabilities);
  std::vector<detail::CandidatePair> matched;
  matched.reserve(kMaxPairs);
  for (auto remote : req.candidates) {
    for (auto& local : candidate_pairs) {
      if (local.local.type != remote.type ||
          local.local.address.host().family() !=
              remote.address.host().family()) {
        continue;
      }
      detail::CandidatePair pair;
      pair.local = local.local;
      pair.local.pair_id = remote.pair_id;
      pair.socket = local.socket;
      pair.remote = remote;
      pair.enabled = remote.type == CandidateType::Host;
      if (!pair.check.Start(remote.address).ok()) {
        continue;
      }
      reply.listeners.push_back(pair.local);
      matched.push_back(std::move(pair));
      break;
    }
  }
  if (matched.empty() && decision.method == PunchMethod::None) {
    services.signals.Send(PunchSignaling::Response(
        *selection, TraversalError{Reason::kUnsupported}));
    Fail(Reason::kUnsupported);
    return;
  }
  candidate_pairs = std::move(matched);
  this->reply = std::move(reply);
  negotiated = true;
  services.signals.Send(PunchSignaling::Response(*selection, *this->reply));
}

coro::Task<void> TraversalTask::RunPunch(Context& context, base::IpAddress ip) {
  PunchContext punch(context, signaling, ip, services.config.stun_servers,
                     services.config.lookup_port_mapping, capabilities.nat,
                     remote_nat,
                     [this](SocketId socket, Candidate local, Candidate remote,
                            PunchMethod method) {
                       return Activate(socket, local, remote, method);
                     });
  auto reason = co_await connector.Connect(punch, decision);
  // A failed STUN or signaling attempt must not cancel a viable host path.
  if (reason != Reason::kNone &&
      std::none_of(
          candidate_pairs.begin(), candidate_pairs.end(), [](auto& pair) {
            return pair.enabled && pair.local.type == CandidateType::Host;
          })) {
    Fail(reason);
  }
}

// The parent owns cancellation and the overall deadline. Each phase only
// waits for its own protocol events. State callbacks can cancel synchronously.
coro::Task<void> TraversalTask::Execute(coro::TaskGroup& replies) {
  if (!Transition(StateName::Gathering)) {
    co_return;
  }
  auto ip = std::find_if(services.config.local_ips.begin(),
                         services.config.local_ips.end(),
                         [](auto address) { return address.IsIPv4(); });
  NatType nat = NatType::Unknown;
  if (services.collector && ip != services.config.local_ips.end() &&
      services.collector->Compatible(services.executor, services.config.network,
                                     *ip)) {
    auto snapshot = services.collector->Snapshot();
    if (snapshot.mapped && snapshot.local.host() == *ip) {
      nat = snapshot.nat_type();
    }
    if (!snapshot.mapped) {
      services.collector->Refresh();
    }
  }
  const bool mapped = services.config.enable_cone &&
                      ip != services.config.local_ips.end() &&
                      !services.config.stun_servers.empty();
  capabilities = {nat, mapped, mapped && services.config.enable_single_sym,
                  mapped && services.config.enable_both_easy,
                  services.config.try_cone_before_sym};
  auto allow = [this](Address address) {
    return ValidAddress(address) && services.cb.allow_candidate(peer, address);
  };
  Context context(
      services.executor, pool, services.config.socket_options, services.budget,
      deadline, [this] { return live() && !selected_pair_index; }, allow,
      [&](SocketId socket) { Subscribe(socket, replies, allow); },
      [this](uint64_t pair_id) { return Probe(pair_id); });
  // AnswerOffer can cause immediate delivery, so freeze the extension
  // capability before negotiation publishes the decision.
  connector.EnableMultiRound(services.config.supports_multi_round &&
                             services.config.supports_multi_round(peer));
  if (services.config.enable_direct) {
    DirectConnector::Gather(context, services.config.local_ips,
                            services.config.enable_ipv6,
                            [&](SocketId socket, Candidate local) {
                              auto& pair = candidate_pairs.emplace_back();
                              pair.socket = socket;
                              pair.local = local;
                            });
  }
  if (!Transition(StateName::Negotiating)) {
    co_return;
  }
  co_await Negotiate();
  if (!live() || !Transition(StateName::Punching)) {
    co_return;
  }
  LOGI("Punching started: tx={} initiator={} active={}", id.ToString(),
       initiator, decision.active_peer == services.config.local_peer_id);
  co_await coro::RunTaskGroup([&](coro::TaskGroup& probes) -> coro::Task<void> {
    for (auto& pair : candidate_pairs) {
      if (pair.enabled) {
        probes.Spawn(&DirectConnector::Probe, std::ref(context),
                     pair.local.pair_id);
      }
    }
    if (decision.method != PunchMethod::None) {
      // A negotiated punch requires the local IPv4 mapping capability.
      if (ip == services.config.local_ips.end()) {
        Fail(Reason::kInvalidCandidate);
        co_return;
      }
      probes.Spawn(&TraversalTask::RunPunch, this, std::ref(context), *ip);
    }
    co_await (initiator ? verified : confirmed);
    probes.Cancel();
  });
  if (initiator) {
    co_await Confirm(services.executor);
  }
}

// Install the replay handler before handing the channel to application code.
void TraversalTask::Publish() {
  auto& pair = candidate_pairs[*selected_pair_index];
  auto io = pool.Find(pair.socket);
  InstallReplay();
  TraversalResult result;
  result.transaction_id = id;
  result.remote_peer = peer;
  result.local_address = io->local();
  result.remote_address = pair.check.peer();
  result.connection_method = ConnectionMethod::Direct;
  if (pair.punch_method) {
    switch (*pair.punch_method) {
      case PunchMethod::ConeToCone:
        result.connection_method = ConnectionMethod::ConeToCone;
        break;
      case PunchMethod::SymToCone:
        result.connection_method = ConnectionMethod::SymToCone;
        break;
      case PunchMethod::EasySymToEasySym:
        result.connection_method = ConnectionMethod::EasySymToEasySym;
        break;
      case PunchMethod::None:
        break;
    }
  }
  result.punch_duration = base::Clock::Get()->Now() - start;
  result.local_nat_type = capabilities.nat;
  result.remote_nat_type = remote_nat;
  result.socket_closed = io->closed_event();
  result.channel = std::move(pending);
  LOGI(
      "Traversal succeeded: tx={} role={} pair={} method={} channel={} "
      "elapsed_ms={} "
      "sent={}",
      id.ToString(), initiator ? "initiator" : "responder", pair.local.pair_id,
      static_cast<int>(result.connection_method), result.channel->id().value,
      result.punch_duration.ToMilliseconds(), sent_packets);
  Transition(StateName::Succeeded);
  services.cb.on_traversal_succeeded(std::move(result));
}

coro::Task<void> TraversalTask::Run() {
  if (live()) {
    // A packet callback cannot suspend. Its replies are children of this
    // transaction. Detach callbacks before draining the last borrowed pair.
    co_await coro::RunTaskGroup(
        [&](coro::TaskGroup& replies) -> coro::Task<void> {
          co_await coro::anyOf(Execute(replies), aborted.get(),
                               services.executor.WaitUntil(deadline));
          subscriptions.clear();
          replies.Cancel();
        });
  }
  published =
      confirmed.triggered() && live() && Transition(StateName::PathReady);
  if (!published) {
    Fail(Reason::kTimeout);
  }
}

coro::Task<void> TraversalTask::Finish() {
  SocketId winner;
  if (published) {
    winner = candidate_pairs[*selected_pair_index].socket;
    Publish();
  } else {
    pending.reset();
    bool cancelled = error == Reason::kCancelled || error == Reason::kStopped;
    if (cancelled) {
      LOGI("Traversal cancelled: tx={} reason={}", id.ToString(),
           FailureName(error));
    } else {
      LOGW("Traversal failed: tx={} role={} reason={} elapsed_ms={} sent={}",
           id.ToString(), initiator ? "initiator" : "responder",
           FailureName(error),
           (base::Clock::Get()->Now() - start).ToMilliseconds(), sent_packets);
    }
    Transition(cancelled ? StateName::Cancelled : StateName::Failed);
    services.cb.on_failed(id, error);
  }
  co_await pool.async_stop(winner);
}

}  // namespace p2p
