#pragma once

#include <unordered_map>
#include <unordered_set>

#include "p2p/agent/agent.h"

namespace p2p {

// Snapshot of the validated path. PeerConn retains the channel.
struct ConnectionInfo {
  PeerId remote_peer;
  TransactionId transaction_id;
  ChannelId channel_id;
  Address local_address;
  Address remote_address;
  NatType local_nat_type{};
  NatType remote_nat_type{};
  ConnectionMethod connection_method{};
  base::TimeDelta punch_duration = base::TimeDelta::FromMilliseconds(0);
};

enum class DisconnectReason { Local, ReceiveError, Stopped };

// One local identity, at most one connection per remote peer.
// Use and destroy on the supplied executor. Await async_stop before teardown.
class PeerConn final : public std::enable_shared_from_this<PeerConn> {
 public:
  struct Callbacks {
    // Inbound requests are rejected by default.
    std::function<bool(PeerId)> on_incoming;
    // Required. Authorize each destination for the authenticated identity.
    std::function<bool(PeerId, Address)> allow_candidate;
    // Runs before delivery of any buffered packets for this connection.
    std::function<void(const ConnectionInfo&)> on_connected;
    // Includes cancellation of an outbound or admitted inbound attempt.
    std::function<void(PeerId, FailureReason)> on_connect_failed;
    // Only for previously connected peers. UDP has no remote close indication.
    std::function<void(PeerId, DisconnectReason)> on_disconnected;
    // Borrowed views are valid only during this callback.
    std::function<void(PeerId, base::ReceiveBatch)> on_receive;
    // For an internally owned collector only.
    std::function<void(const NatInfo&)> on_nat_changed;
  };
  using SendCallback = std::function<void(base::Status)>;
  using SendBatchCallback = TransportChannel::SendBatchCallback;

  // An optional shared collector must be started and stopped by its owner.
  // Background drains retain the connection until their callbacks finish.
  static std::shared_ptr<PeerConn>
  Create(Config, base::Executor&, std::shared_ptr<NatCollector> collector = {});
  PeerConn(const PeerConn&) = delete;
  ~PeerConn();

  // Configure callbacks and the authenticated signal sender before Start.
  void SetCallbacks(Callbacks);
  Signalling& signalling();
  base::Status Start();
  base::Status DetectNat();
  NatInfo GetNatInfo() const;
  void NotifyNetworkChanged(NetworkId);
  Statistics GetStatistics() const;

  // A synchronous rejection does not produce a failure callback.
  base::Status Connect(PeerId, const ConnectOptions& = {});
  bool IsConnected(PeerId) const;
  size_t ConnectionCount() const;

  // One UDP datagram per buffer. Keep payloads unchanged until completion.
  // Synchronous rejection skips the callback.
  base::Status Send(PeerId, base::ConstBuffer, SendCallback);
  base::Status SendBatch(PeerId,
                         std::span<const base::ConstBuffer>,
                         SendBatchCallback);
  base::coro::Task<base::SendBatchResult> async_send_batch(
      PeerId,
      std::span<const base::ConstBuffer>);

  // Cancel an attempt or drain one channel without waiting on shared listeners.
  base::coro::Task<void> async_disconnect(PeerId);
  // Terminal. Drain all tasks, channels and sockets before executor shutdown.
  base::coro::Task<void> async_stop();

 private:
  enum class Phase { Connecting, Connected, Closing };
  struct Peer {
    explicit Peer(TransactionId id) : transaction(id) {}
    // Stable local ID, including when simultaneous open changes the wire ID.
    TransactionId transaction;
    Phase phase = Phase::Connecting;
    // Present from handoff through completion of async_close.
    std::unique_ptr<TransportChannel> channel;
    // Join concurrent disconnects of this generation only.
    std::shared_ptr<base::coro::Event> done =
        std::make_shared<base::coro::Event>();
  };

  struct PeerIdHash {
    size_t operator()(const PeerId&) const noexcept;
  };

  PeerConn(base::Executor&, std::unique_ptr<Agent>);
  void Failed(TransactionId, FailureReason);
  void Connected(TraversalResult);
  TransportChannel* Channel(PeerId) const;
  std::shared_ptr<base::coro::Event> Close(PeerId, DisconnectReason);
  static base::coro::Task<void> DrainChannel(std::shared_ptr<PeerConn>,
                                             PeerId,
                                             DisconnectReason);
  static base::coro::Task<void> Stop(std::shared_ptr<PeerConn>);
  static base::coro::Task<void> Drain(std::shared_ptr<PeerConn>);

  // All peer state and application callbacks run on this executor.
  base::Executor& executor_;
  // Creates paths and owns the signalling endpoint.
  std::unique_ptr<Agent> agent_;
  Callbacks callbacks_;
  // One entry from task admission through channel shutdown.
  std::unordered_map<PeerId, Peer, PeerIdHash> peers_;
  // A shared listener can outlive every channel that used it.
  std::unordered_set<std::shared_ptr<base::coro::Event>> socket_events_;
  bool started_ = false;
  bool stopping_ = false;
  // Concurrent stop requests join the same drain.
  base::coro::Event stopped_;
};

}  // namespace p2p
