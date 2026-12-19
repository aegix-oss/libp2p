#pragma once
#include "p2p/punch/punch_context.h"
#include "p2p/punch/punch_listener.h"

namespace p2p {

// Each transaction has a separate mailbox. A synchronous delivery can precede
// its coroutine waiter. Retransmissions share both the event and the result.
struct PunchRequest {
  std::optional<TraversalMessage> message;
  std::optional<TraversalPayload> result;
  base::coro::Event ready;
};

struct PunchInbox {
  std::optional<Address> observed;
  PunchMethod method = PunchMethod::ConeToCone;
  SocketId listener_socket;
  NatType remote_nat = NatType::Unknown;
  Candidate target;
  PunchRequest selection;
  PunchRequest batch;
};

class PunchServer {
 public:
  explicit PunchServer(PunchListenerPool& pool) : pool_(pool) {}
  // The manager checks the transaction, direction and session before dispatch.
  bool Receive(PunchSignaling&, PunchInbox&, TraversalMessage);
  base::coro::Task<FailureReason> Serve(PunchContext&, PunchInbox&);

 private:
  static std::optional<Candidate> Target(const PunchInbox&,
                                         const TraversalMessage&);
  static bool IsRetry(const TraversalMessage&, const TraversalMessage&);
  PunchListenerPool& pool_;
};
}  // namespace p2p
