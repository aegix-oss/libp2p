#pragma once

#include <array>

#include "p2p/punch/punch_client.h"
#include "p2p/punch/punch_round.h"
#include "p2p/punch/punch_server.h"
#include "p2p/punch/sym_punch_lock.h"

namespace p2p {

// One per traversal. Requests can arrive before Connect starts waiting.
class PunchConnector {
 public:
  PunchConnector(PeerId local, PunchListenerPool& pool, SymPunchLock& lock)
      : local_(local), pool_(pool), lock_(lock), server_(pool) {}

  // Set before negotiation can deliver the first listener request.
  void EnableMultiRound(bool enabled) { multi_ = enabled; }

  // Route an inbound request to its round. True identifies a duplicate
  // for the manager's statistics, including a replay of a cached reply.
  bool HandleMessage(PunchSignaling&, PunchDecision, TraversalMessage);

  // Remember an early probe's source for the matching listener. The server
  // still checks the address policy before using it as a reverse target.
  void Observe(SocketId socket, uint64_t pair_id, Address peer);

  // Run the negotiated role within the traversal deadline. The parent task
  // verifies connectivity and confirms the winning candidate separately.
  base::coro::Task<FailureReason> Connect(PunchContext&, PunchDecision);

 private:
  // Follow the active peer's round transitions on the passive side.
  base::coro::Task<FailureReason> Serve(PunchContext&, PunchDecision);

  // Compared with active_peer to select our role independently of which
  // peer initiated the connection.
  PeerId local_;

  // Agent-owned listener cache. Check capacity before accepting a selection.
  PunchListenerPool& pool_;

  // Shared by both roles across this agent. Active attempts wait for the
  // lock, passive attempts reply Busy on contention. Cone attempts bypass it.
  SymPunchLock& lock_;

  // Sends listener selections and reverse probe requests for active rounds.
  PunchClient client_;

  // Handles inbound requests and runs reverse probes on borrowed listeners.
  PunchServer server_;

  // Per-round requests, cached replies and early probe source. Slot zero
  // is the cone round. Later slots isolate successive symmetric rounds.
  std::array<PunchInbox, rounds::kCount> inbox_;

  // Latest inbound selection index. New batches use this slot, while
  // retransmissions can still match a previous slot by request ID.
  unsigned current_ = 0;

  // Per-traversal capability shared by outbound scheduling and inbound
  // admission. Disabled peers use at most one symmetric round.
  bool multi_ = false;

  // Hold the passive symmetric lock between accepting a selection in
  // HandleMessage and moving the lease into Serve for that round.
  SymPunchLock::Lease reserved_;
};
}  // namespace p2p
