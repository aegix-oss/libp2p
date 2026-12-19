#pragma once
#include "base/clock.h"
#include "p2p/agent/agent.h"
#include "p2p/core/handshake.h"
#include "p2p/core/transport_channel.h"
#include "p2p/nat/nat_collector.h"
#include "p2p/punch/punch_connector.h"
#include "p2p/punch/punch_server.h"
#include "p2p/socket_pool/socket_pool.h"

namespace p2p::detail {
// A pair has its own challenge even when several transactions use the
// same listener. Only enabled pairs can process authenticated control traffic.
struct CandidatePair {
  Candidate local;
  Candidate remote;
  SocketId socket;
  ConnectivityCheck check;
  std::optional<PunchMethod> punch_method;
  bool enabled = false;
};

// A weak socket reference lets the responder repeat an ACK without prolonging
// the channel lifetime.
struct ConfirmationReplay {
  std::weak_ptr<SharedUdpSocket> socket;
  Address peer;
  HandshakePacket ack;
  base::Timestamp expires;
  base::Timestamp next = base::Timestamp::Zero();
  bool responder = false;
  bool Handle(const base::ReceivedDatagram&);
  static base::coro::Task<void> Expire(base::Executor*,
                                       SharedUdpSocket::Subscription,
                                       std::shared_ptr<base::coro::Event>);
};

}  // namespace p2p::detail

namespace p2p {

// Borrowed until the manager has drained this task. No access to the
// active table, admission policy or other transactions.
struct TraversalServices {
  const Config& config;
  base::Executor& executor;
  const Callbacks& cb;
  Signalling& signals;
  PunchListenerPool& listeners;
  SymPunchLock& sym_lock;
  std::shared_ptr<PendingBudget> budget;
  NatCollector* collector;
};

bool AllowedCandidates(const Callbacks&, PeerId, const std::vector<Candidate>&);

// The initiator owns final route confirmation even when the remote peer
// executes the client strategy. No method-specific retry timer lives here.
struct TraversalTask : std::enable_shared_from_this<TraversalTask> {
  TraversalTask(PeerId, TransactionId, SessionToken, TraversalServices);
  base::coro::Task<void> Run();
  // Called after deregistration so terminal callbacks may reconnect.
  base::coro::Task<void> Finish();
  bool Receive(SignalRoute, TraversalMessage);
  ~TraversalTask();

  PeerId peer;
  ConnectOptions options;
  std::optional<TraversalMessage> selection;
  std::optional<TraversalNegotiated> reply;
  PunchSignaling signaling;
  PunchConnector connector;
  // Two direct candidates, one ordinary round and bounded symmetric rounds.
  static constexpr size_t kMaxPairs = 2 + rounds::kCount;
  static constexpr size_t kMaxSockets = 2 + rounds::kCount;
  static constexpr unsigned kSendBudget = 512;
  PunchCapabilities capabilities;
  PunchDecision decision;
  NatType remote_nat{};
  base::coro::Event verified;

  bool live() const;
  void Fail(FailureReason);
  // Match the ID assigned by the initiator, even after local reordering.
  detail::CandidatePair* FindPair(uint64_t pair_id);
  // Consume punch traffic, including malformed control packets. Return false
  // only when the shared socket should try another handler. The datagram is
  // borrowed for this call, so asynchronous replies copy the challenge.
  bool HandleHandshakePacket(base::coro::TaskGroup& replies,
                             SocketId socket,
                             const base::ReceivedDatagram& datagram,
                             const std::function<bool(Address)>& allow);
  // Only the initiator may select a path, for both direct and cone traversal.
  base::coro::Task<void> Confirm(base::Executor&);
  // Install a short-lived handler before handoff so the responder can stop
  // first.
  void InstallReplay();

  // Local cancellation uses id. Simultaneous open can replace wire and token.
  TransactionId id;
  TransactionId wire;
  SessionToken token;
  SocketPool pool;
  ChannelId channel_id;
  base::Timestamp start = base::Clock::Get()->Now();
  base::Timestamp deadline;
  bool initiator = true;
  bool negotiated = false;
  bool published = false;
  FailureReason error = FailureReason::kNone;
  base::coro::Event aborted;
  std::vector<detail::CandidatePair> candidate_pairs;
  std::vector<SharedUdpSocket::Subscription> subscriptions;
  // This local vector index is fixed once selected. It never goes on the wire.
  std::optional<size_t> selected_pair_index;
  // The task owns the reserved route until publication.
  std::unique_ptr<TransportChannel> pending;
  base::coro::Event confirmed;
  unsigned sent_packets = 0;

  void Subscribe(SocketId,
                 base::coro::TaskGroup&,
                 std::function<bool(Address)>);
  bool Activate(SocketId, Candidate, Candidate, PunchMethod);
  base::coro::Task<void> Probe(uint64_t);

 private:
  TraversalServices services;
  bool Transition(TraversalState);
  base::coro::Task<void> Negotiate();
  base::coro::Task<void> SendOffer();
  void AnswerOffer();
  base::coro::Task<void> RunPunch(Context&, base::IpAddress);
  base::coro::Task<void> Execute(base::coro::TaskGroup&);
  void Publish();
  base::coro::Task<void> Send(detail::CandidatePair&,
                              HandshakePacketType,
                              Challenge);
  bool Prepare(size_t, Challenge);
  Challenge nonce_;
  unsigned attempts_ = 0;
};

}  // namespace p2p
