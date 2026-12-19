#pragma once
#include <functional>
#include <memory>

#include "base/coroutine/coroutine.h"
#include "base/executor.h"
#include "p2p/signalling/codec.h"

namespace p2p {

// Routing is independent of task ownership, admission and replay history.
enum class SignalRoute { Drop, Negotiation, Request, Response, Unsupported };

SignalRoute ClassifySignal(PeerId local,
                           PeerId authenticated_peer,
                           const TraversalMessage& message);

// Correlates asynchronous transport errors with an outstanding request.
struct SendId {
  TransactionId transaction;
  uint64_t request;
  SessionToken token;
  Operation operation;
  MessageKind kind;
  PeerId peer;
};

// Executor-confined transport adapter. Dropping the endpoint invalidates
// queued messages. The caller supplies the authenticated sender identity.
class Signalling {
 public:
  using Sender = std::function<void(const PeerId&, TraversalMessage)>;
  using FrameSender = std::function<bool(const PeerId&, SendId, SignalFrame)>;
  using Dispatch = std::function<void(SignalRoute, PeerId, TraversalMessage)>;
  Signalling(base::Executor&, PeerId);
  Signalling(const Signalling&) = delete;
  Signalling& operator=(const Signalling&) = delete;
  void SetSender(Sender);
  void SetFrameSender(FrameSender);
  void NotifySendFailure(const SendId&);
  bool ReceiveFrame(PeerId authenticated_peer, std::span<const std::byte>);
  bool HasSender() const;
  void Start(Dispatch);
  void Stop();
  void Send(TraversalMessage);
  void Receive(PeerId authenticated_peer, TraversalMessage);

 private:
  friend class PeerConn;
  // Standalone Agent accepts multiple peers. PeerConn binds one before Start.
  PeerId bound_peer_{};
  struct DispatchContext;
  base::Executor& executor_;
  PeerId local_;
  std::shared_ptr<Sender> sender_;
  std::shared_ptr<FrameSender> frame_sender_;
  std::shared_ptr<DispatchContext> dispatch_context_;
};

// One serialized request stream per transaction. Each call registers before
// invoking application code. Incoming requests use the independent server path.
class PunchSignaling {
 public:
  using Send = std::function<void(TraversalMessage)>;

  void Bind(PeerId local,
            PeerId remote,
            TransactionId wire,
            SessionToken token,
            Send send);
  static TraversalMessage Response(const TraversalMessage&, TraversalPayload);
  void Reply(const TraversalMessage&, TraversalPayload);
  bool Deliver(TraversalMessage message);
  void Interrupt();
  base::coro::Task<TraversalPayload> async_request(base::Executor&,
                                                   Operation,
                                                   TraversalPayload,
                                                   base::Timestamp deadline);

 private:
  struct Pending {
    TraversalMessage request;
    base::coro::Event ready;
    TraversalPayload result = TraversalError{FailureReason::kTimeout};
  };

  TraversalMessage identity_;
  Send send_;
  uint64_t sequence_ = 0;
  // The suspended coroutine owns the waiter. Cancellation drops it even if
  // no response arrives, so a late delivery cannot wake a reused operation.
  std::weak_ptr<Pending> pending_;
};

}  // namespace p2p
