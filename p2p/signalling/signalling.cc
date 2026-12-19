#include "p2p/signalling/signalling.h"

#include "base/clock.h"

namespace p2p {
namespace coro = base::coro;

struct Signalling::DispatchContext {
  Dispatch dispatch;
  size_t pending_messages = 0;
};

Signalling::Signalling(base::Executor& e, PeerId local)
    : executor_(e), local_(local) {}

void Signalling::SetSender(Sender sender) {
  frame_sender_.reset();
  sender_ = sender ? std::make_shared<Sender>(std::move(sender)) : nullptr;
}

void Signalling::SetFrameSender(FrameSender sender) {
  sender_.reset();
  frame_sender_ =
      sender ? std::make_shared<FrameSender>(std::move(sender)) : nullptr;
}

bool Signalling::HasSender() const {
  return sender_ || frame_sender_;
}

void Signalling::Start(Dispatch dispatch) {
  dispatch_context_ = std::make_shared<DispatchContext>();
  dispatch_context_->dispatch = std::move(dispatch);
}

void Signalling::Stop() {
  dispatch_context_.reset();
  sender_.reset();
  frame_sender_.reset();
}

void Signalling::Send(TraversalMessage message) {
  if (!dispatch_context_) {
    return;
  }
  if (auto send = frame_sender_) {
    SendId id{message.transaction_id, message.request_id, message.session_token,
              message.type,           message.kind,       message.remote_peer};
    auto frame = EncodeSignal(message);
    if (!frame || !(*send)(id.peer, id, std::move(*frame))) {
      NotifySendFailure(id);
    }
    return;
  }
  auto sender = sender_;
  if (!sender || !dispatch_context_) {
    return;
  }
  auto peer = message.remote_peer;
  (*sender)(peer, std::move(message));
}

void Signalling::NotifySendFailure(const SendId& id) {
  // Replies are replayable. Only a matching, still pending outbound request
  // may be completed by a delayed transport error.
  if (id.kind != MessageKind::Request) {
    return;
  }
  Receive(id.peer, {id.transaction, id.request, id.token, id.operation,
                    MessageKind::Response, id.peer, local_,
                    TraversalError{FailureReason::kSignalingFailed}});
}

bool Signalling::ReceiveFrame(PeerId peer, std::span<const std::byte> frame) {
  if ((!bound_peer_.empty() && peer != bound_peer_) || !dispatch_context_ ||
      !dispatch_context_->dispatch ||
      dispatch_context_->pending_messages >= 128) {
    return false;
  }
  auto message = DecodeSignal(frame);
  if (!message || ClassifySignal(local_, peer, *message) == SignalRoute::Drop) {
    return false;
  }
  Receive(peer, std::move(*message));
  return true;
}

void Signalling::Receive(PeerId peer, TraversalMessage message) {
  if ((!bound_peer_.empty() && peer != bound_peer_) || !dispatch_context_ ||
      !dispatch_context_->dispatch ||
      dispatch_context_->pending_messages >= 128) {
    return;
  }
  auto route = ClassifySignal(local_, peer, message);
  if (route == SignalRoute::Drop) {
    return;
  }
  ++dispatch_context_->pending_messages;
  executor_.Post([weak = std::weak_ptr<DispatchContext>(dispatch_context_),
                  route, peer, message = std::move(message)]() mutable {
    if (auto context = weak.lock()) {
      --context->pending_messages;
      context->dispatch(route, peer, std::move(message));
    }
  });
}

SignalRoute ClassifySignal(PeerId local,
                           PeerId authenticated_peer,
                           const TraversalMessage& message) {
  if (authenticated_peer.empty() || authenticated_peer == local ||
      authenticated_peer != message.local_peer ||
      message.remote_peer != local || message.transaction_id.empty() ||
      message.session_token.empty() || !message.request_id) {
    return SignalRoute::Drop;
  }
  if (message.kind == MessageKind::Response) {
    return SignalRoute::Response;
  }
  if (message.kind != MessageKind::Request) {
    return SignalRoute::Drop;
  }
  switch (message.type) {
    case Operation::NegotiateTraversal:
      return SignalRoute::Negotiation;
    case Operation::SelectPunchListener:
    case Operation::SendPunchPacketCone:
    case Operation::SendPunchPacketEasySym:
    case Operation::SendPunchPacketBothEasySym:
      return SignalRoute::Request;
    default:
      return SignalRoute::Unsupported;
  }
}

void PunchSignaling::Bind(PeerId local,
                          PeerId remote,
                          TransactionId wire,
                          SessionToken token,
                          Send send) {
  identity_ = {
      wire,  0,      token, Operation::NegotiateTraversal, MessageKind::Request,
      local, remote, {}};
  send_ = std::move(send);
}

TraversalMessage PunchSignaling::Response(const TraversalMessage& request,
                                          TraversalPayload payload) {
  return {request.transaction_id, request.request_id,    request.session_token,
          request.type,           MessageKind::Response, request.remote_peer,
          request.local_peer,     std::move(payload)};
}

void PunchSignaling::Reply(const TraversalMessage& request,
                           TraversalPayload payload) {
  send_(Response(request, std::move(payload)));
}

bool PunchSignaling::Deliver(TraversalMessage message) {
  auto pending = pending_.lock();
  if (!pending || pending->ready.triggered()) {
    return false;
  }
  const auto& request = pending->request;
  if (message.kind != MessageKind::Response || message.type != request.type ||
      message.transaction_id != request.transaction_id ||
      message.request_id != request.request_id ||
      message.session_token != request.session_token ||
      message.local_peer != request.remote_peer ||
      message.remote_peer != request.local_peer) {
    return false;
  }
  if (auto error = std::get_if<TraversalError>(&message.payload)) {
    if (error->reason == FailureReason::kNone) {
      return false;
    }
  } else if (!((request.type == Operation::NegotiateTraversal &&
                std::holds_alternative<TraversalNegotiated>(message.payload)) ||
               (request.type == Operation::SelectPunchListener &&
                std::holds_alternative<ListenerSelected>(message.payload)) ||
               ((request.type == Operation::SendPunchPacketCone ||
                 request.type == Operation::SendPunchPacketEasySym ||
                 request.type == Operation::SendPunchPacketBothEasySym) &&
                std::holds_alternative<PunchCompleted>(message.payload)))) {
    return false;
  }
  pending->result = std::move(message.payload);
  pending->ready.trigger();
  return true;
}

void PunchSignaling::Interrupt() {
  // A simultaneous open may supersede our outgoing negotiation.
  if (auto pending = pending_.lock(); pending && !pending->ready.triggered()) {
    pending->result = TraversalError{FailureReason::kCancelled};
    pending->ready.trigger();
  }
}

coro::Task<TraversalPayload> PunchSignaling::async_request(
    base::Executor& executor,
    Operation operation,
    TraversalPayload payload,
    base::Timestamp deadline) {
  // A second concurrent request would orphan the original response waiter.
  if (!pending_.expired()) {
    co_return TraversalError{FailureReason::kBusy};
  }
  auto pending = std::make_shared<Pending>();
  pending->request = identity_;
  pending->request.type = operation;
  pending->request.request_id = ++sequence_;
  pending->request.payload = std::move(payload);
  pending_ = pending;
  while (!pending->ready.triggered() && base::Clock::Get()->Now() < deadline) {
    send_(pending->request);
    // Local adapters can complete or interrupt the request inline. In that
    // case there is no timer to arm and no outstanding wait to cancel.
    if (pending->ready.triggered()) {
      break;
    }
    auto next =
        base::Clock::Get()->Now() + base::TimeDelta::FromMilliseconds(100);
    co_await coro::anyOf(pending->ready.get(),
                         executor.WaitUntil(next < deadline ? next : deadline));
  }
  pending_.reset();
  co_return std::move(pending->result);
}

}  // namespace p2p
