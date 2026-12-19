#include "p2p/punch/punch_server.h"
#include "p2p/punch/algorithms/algorithms.h"
#include "p2p/punch/punch_round.h"

namespace p2p {
namespace coro = base::coro;
using Reason = FailureReason;

bool PunchServer::Receive(PunchSignaling& signaling,
                          PunchInbox& inbox,
                          TraversalMessage message) {
  const bool selecting = message.type == Operation::SelectPunchListener;
  auto& slot = selecting ? inbox.selection : inbox.batch;
  // Selection routing was checked by the connector before reserving a lock.
  if (!selecting) {
    auto target = Target(inbox, message);
    if (!target) {
      signaling.Reply(message, TraversalError{Reason::kInvalidCandidate});
      return false;
    }
    if (!slot.message) {
      inbox.target = *target;
    }
  }
  if (slot.message) {
    // A duplicate may replay a result, but must never wake Serve twice.
    if (!IsRetry(*slot.message, message)) {
      return false;
    }
    if (slot.result) {
      signaling.Reply(message, *slot.result);
    }
    return true;
  }
  slot.message = std::move(message);
  slot.ready.trigger();
  return false;
}

coro::Task<Reason> PunchServer::Serve(PunchContext& punch, PunchInbox& inbox) {
  auto reply = [&](PunchRequest& slot, TraversalPayload payload) {
    slot.result = std::move(payload);
    punch.signaling.Reply(*slot.message, *slot.result);
  };
  auto& selection = inbox.selection;
  co_await selection.ready;
  auto request = std::get<SelectPunchListener>(selection.message->payload);
  std::shared_ptr<PunchListener> listener;
  auto reason = co_await pool_.Acquire(
      punch, request.force_new || inbox.method != PunchMethod::ConeToCone,
      request.prefer_port_mapping &&
          inbox.method != PunchMethod::EasySymToEasySym,
      listener, rounds::Index(request.pair_id));
  if (reason != Reason::kNone) {
    reply(selection, TraversalError{reason});
    co_return reason;
  }
  auto socket = punch.core.AttachSocket(listener->io);
  // A predicted mapping belongs to this transaction. Reusing it in a second
  // transaction could change the port sequence before verification.
  if (inbox.method != PunchMethod::ConeToCone) {
    pool_.Detach(listener);
  }
  if (!socket) {
    reply(selection, TraversalError{Reason::kSocketError});
    co_return Reason::kSocketError;
  }
  inbox.remote_nat = punch.remote_nat;
  inbox.listener_socket = socket;
  Candidate local{request.pair_id, listener->mapped,
                  CandidateType::ServerReflexive};
  reply(selection, ListenerSelected{local});

  // The listener may be shared. Only this transaction can authorize its
  // reverse target. Address changes are checked again on the UDP receive core.
  auto& batch = inbox.batch;
  co_await batch.ready;
  SendPunchPacketCone job;
  job.pair_id = request.pair_id;
  if (auto cone = std::get_if<SendPunchPacketCone>(&batch.message->payload)) {
    job = *cone;
  }
  auto remote = inbox.target;
  if (inbox.observed && inbox.observed->host() == remote.address.host() &&
      punch.Allows(*inbox.observed)) {
    remote.address = *inbox.observed;
  }
  if (!punch.Allows(remote.address) || !punch.core.running() ||
      !punch.activate(socket, local, remote, inbox.method)) {
    reply(batch, TraversalError{Reason::kInvalidCandidate});
    co_return Reason::kInvalidCandidate;
  }
  for (unsigned i = 0; i < job.batches && punch.core.running(); ++i) {
    listener->activity = base::Clock::Get()->Now();
    co_await punch.core.probe(job.pair_id);
    if (i + 1 < job.batches) {
      co_await punch.core.executor.WaitFor(
          base::TimeDelta::FromMilliseconds(job.interval_ms));
    }
  }
  reply(batch, PunchCompleted{});
  co_return Reason::kNone;
}

std::optional<Candidate> PunchServer::Target(const PunchInbox& inbox,
                                             const TraversalMessage& message) {
  const auto& selection = inbox.selection;
  if (!selection.message || !selection.result ||
      message.request_id <= selection.message->request_id) {
    return {};
  }
  auto selected = std::get_if<ListenerSelected>(&*selection.result);
  if (!selected) {
    return {};
  }
  const Candidate& listener = selected->listener;
  switch (inbox.method) {
    case PunchMethod::ConeToCone:
      if (message.type == Operation::SendPunchPacketCone) {
        if (auto p = std::get_if<SendPunchPacketCone>(&message.payload)) {
          return algorithms::RunConeServer(*p, listener.pair_id);
        }
      }
      break;
    case PunchMethod::SymToCone:
      if (message.type == Operation::SendPunchPacketEasySym) {
        if (auto p = std::get_if<SendPunchPacketEasySym>(&message.payload)) {
          return algorithms::RunSymServer(*p, listener, inbox.remote_nat);
        }
      }
      break;
    case PunchMethod::EasySymToEasySym:
      if (message.type == Operation::SendPunchPacketBothEasySym) {
        if (auto p =
                std::get_if<SendPunchPacketBothEasySym>(&message.payload)) {
          return algorithms::RunBothEasyServer(*p, listener.pair_id);
        }
      }
      break;
    case PunchMethod::None:
      break;
  }
  return {};
}

bool PunchServer::IsRetry(const TraversalMessage& first,
                          const TraversalMessage& current) {
  if (first.request_id != current.request_id || first.type != current.type) {
    return false;
  }
  // Both messages have passed the operation-specific type checks.
  if (first.type == Operation::SelectPunchListener) {
    return std::get<SelectPunchListener>(first.payload) ==
           std::get<SelectPunchListener>(current.payload);
  }
  if (first.type == Operation::SendPunchPacketEasySym) {
    return std::get<SendPunchPacketEasySym>(first.payload) ==
           std::get<SendPunchPacketEasySym>(current.payload);
  }
  if (first.type == Operation::SendPunchPacketBothEasySym) {
    return std::get<SendPunchPacketBothEasySym>(first.payload) ==
           std::get<SendPunchPacketBothEasySym>(current.payload);
  }
  return std::get<SendPunchPacketCone>(first.payload) ==
         std::get<SendPunchPacketCone>(current.payload);
}

}  // namespace p2p
