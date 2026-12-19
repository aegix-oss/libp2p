#pragma once
#include "base/clock.h"
#include "p2p/core/transport_channel.h"
#include "p2p/nat/nat_collector.h"
#include "p2p/nat/nat_types.h"
#include "p2p/signalling/signalling.h"

namespace p2p {

class TraversalTaskManager;

// A successful connection reports the path that actually won.
enum class ConnectionMethod { Direct, ConeToCone, SymToCone, EasySymToEasySym };

enum class TraversalState {
  Gathering,
  Negotiating,
  Punching,
  PathReady,
  Succeeded,
  Failed,
  Cancelled
};

// All candidates on this executor share the early packet budget.
struct Config {
  PeerId local_peer_id;
  // Bind ephemeral ports on one or two concrete local IPs. Wildcards are
  // invalid.
  std::vector<base::IpAddress> local_ips;
  // Use at most five resolved IPv4 STUN servers. Cone traversal needs at least
  // one.
  std::vector<Address> stun_servers;
  base::SocketOptions socket_options;
  size_t max_pending_channel_bytes = 65536;
  size_t max_pending_channel_datagrams = 64;
  size_t max_pending_bytes_total = 4194304;
  size_t max_pending_datagrams_total = 4096;
  size_t max_parallel_punches = 8;
  // This deadline covers gathering, signaling, validation and confirmation
  // retries.
  base::TimeDelta connect_timeout = base::TimeDelta::FromMilliseconds(5000);
  bool enable_direct = true;
  bool enable_ipv6 = true;
  bool enable_cone = true;
  bool try_cone_before_sym = true;
  NetworkId network{};
  bool enable_single_sym = true;
  bool enable_both_easy = true;
  // Optional lookup of a live UDP mapping for a bound socket. Never block.
  MappingProvider lookup_port_mapping;
  // True only when the authenticated signalling transport has negotiated
  // multi-round support with this peer. Absent or false keeps v1 behavior.
  std::function<bool(PeerId)> supports_multi_round;
};

// Expired hints never influence selection. Each transaction must validate both
// directions.
struct ConnectOptions {
  ChannelId channel_id{};
  std::optional<NatInfo> remote_nat;
  // Hints only reorder authorized candidates. They never grant permission to
  // send.
  std::vector<Address> direct_candidates;
  base::TimeDelta validity = base::TimeDelta::FromMilliseconds(5000);
};

// Move the channel out of the success result to retain it independently of the
// Agent. Addresses describe the actual local binding and the validated packet
// source.
struct TraversalResult {
  TransactionId transaction_id;
  PeerId remote_peer;
  Address local_address;
  Address remote_address;
  NatType local_nat_type{};
  NatType remote_nat_type{};
  ConnectionMethod connection_method{};
  base::TimeDelta punch_duration = base::TimeDelta::FromMilliseconds(0);
  // Stop the agent and close all channels sharing this socket before
  // awaiting socket_closed. A cached listener can outlive a single channel.
  std::shared_ptr<base::coro::Event> socket_closed;
  std::unique_ptr<TransportChannel> channel;
};

// Count successful traversal sends, excluding STUN, application data and
// post-handoff ACKs.
struct Statistics {
  uint64_t started{};
  uint64_t succeeded{};
  uint64_t failed{};
  uint64_t cancelled{};
  uint64_t sent_packets{};
  uint64_t duplicate_requests{};
  size_t active{};
};

// Callbacks run serially on the executor. Copy peer IDs and move messages
// before crossing threads.
struct Callbacks {
  std::function<void(const PeerId&, TraversalMessage)> send_traversal_message;
  // Reject inbound requests by default. An empty optional rejects, while
  // ChannelId{} requests allocation.
  std::function<std::optional<ChannelId>(const PeerId&,
                                         const NegotiateTraversal&)>
      on_incoming;
  // Required. Check the authenticated peer, destination network and port before
  // permitting probes.
  std::function<bool(const PeerId&, Address)> allow_candidate;
  std::function<void(TraversalResult)> on_traversal_succeeded;
  std::function<void(TransactionId, FailureReason)> on_failed;
  std::function<void(TransactionId, TraversalState)> on_state_changed;
  std::function<void(const NatInfo&)> on_nat_changed;
  // Once per admitted inbound or outbound task, before any terminal callback.
  // Role arbitration preserves this local transaction ID.
  std::function<void(PeerId, TransactionId)> on_traversal_started;
};

// Pending tasks retain the manager independently. Avoid capturing a raw Agent
// pointer.
class Agent final {
 public:
  static std::unique_ptr<Agent> Create(Config, base::Executor&);
  // The caller starts the shared collector and owns its change callback and
  // shutdown. Use the same executor, network and IPv4 interface.
  static std::unique_ptr<Agent> Create(Config,
                                       base::Executor&,
                                       std::shared_ptr<NatCollector>);
  Signalling& signalling();
  ~Agent();
  Agent(const Agent&) = delete;
  // Install callbacks before Start. Startup validates configuration without
  // binding a permanent socket.
  void SetCallbacks(Callbacks);
  base::Status Start();
  // Ask the background collector to refresh. Concurrent requests coalesce.
  base::Status DetectNat();
  // Invalidate snapshots and unconfirmed paths after an interface change.
  void NotifyNetworkChanged(NetworkId network);
  NatInfo GetNatInfo() const;
  // Each accepted local ID receives exactly one success or failure callback.
  base::StatusOr<TransactionId> Connect(PeerId, const ConnectOptions& = {});
  // Use the peer identity from the authenticated transport. Input is deferred
  // to prevent reentrancy.
  void HandleTraversalMessage(PeerId authenticated_peer, TraversalMessage);
  // Cancel by local ID. Published channels cannot be revoked through this API.
  void Cancel(TransactionId);
  // Report the wire ID from the failed message. Simultaneous open may change
  // it.
  void NotifySendFailure(TransactionId);
  Statistics GetStatistics() const;
  // Drain tasks, diagnostics and unpublished sockets before destruction. No
  // callbacks follow completion.
  base::coro::Task<void> async_stop();

 private:
  explicit Agent(std::shared_ptr<TraversalTaskManager>);
  std::shared_ptr<TraversalTaskManager> manager_;
};

}  // namespace p2p
