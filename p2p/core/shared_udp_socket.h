#pragma once

#include <functional>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "base/coroutine/coroutine.h"
#include "base/executor.h"
#include "base/network/udp_socket.h"
#include "p2p/core/ids.h"

namespace p2p {

// One budget for all sockets on an IO service.
struct PendingBudget {
  // Maximum payload bytes retained before one channel first subscribes.
  size_t channel_bytes = 65536;
  // Maximum datagrams retained for that channel, including empty packets.
  size_t channel_packets = 64;
  // Maximum queued payload bytes across the entire service.
  size_t total_bytes = 4194304;
  // Maximum queued datagrams across all sockets sharing this budget.
  size_t total_packets = 4096;
  // Current service-wide payload bytes. Updated by channel queues.
  size_t bytes = 0;
  // Current number of queued datagrams. Delivery or close releases capacity.
  size_t packets = 0;
  // Channel IDs reserved until their operations have drained.
  std::unordered_set<uint64_t> ids;
  // Next automatic ID candidate. Allocation skips zero and reserved IDs.
  uint64_t next = 1;
};

// Share one bound UDP socket, one receive subscription and one send queue. All
// operations and final release run on the owning executor thread.
class SharedUdpSocket : public std::enable_shared_from_this<SharedUdpSocket> {
 public:
  // Strong reference held by candidates, channels and active operations.
  using Ptr = std::shared_ptr<SharedUdpSocket>;
  // Inspect a borrowed packet synchronously. Return true to stop dispatch or
  // false to let the next handler inspect it.
  using PacketHandler = std::function<bool(const base::ReceivedDatagram&)>;
  // Optional notification for a socket-wide receive failure.
  using ReceiveErrorHandler = std::function<void(base::Status)>;

  // Keep this opaque token while subscribed. Releasing the last copy
  // unregisters the handler after any active callback finishes.
  using Subscription = std::shared_ptr<const void>;

  // Start asynchronous native closure when the last strong reference goes
  // away.
  ~SharedUdpSocket();

  // Open, bind and subscribe using the supplied base options. Port zero
  // selects an ephemeral port. Wildcard binds require destination metadata.
  // Pass the same non-null budget to every socket of one service.
  static base::StatusOr<Ptr> Open(base::Executor&,
                                  base::SocketAddress,
                                  const base::SocketOptions&,
                                  std::shared_ptr<PendingBudget>);

  // Register a consumer and return its lifetime token. Prefer weak captures
  // when a callback refers back to its owner.
  Subscription RegisterPacketHandler(int priority,
                                     PacketHandler handler,
                                     ReceiveErrorHandler error_handler = {});

  // Bound address with the actual port. The IP can still be a wildcard.
  base::SocketAddress local() const { return local_; }

  // Borrow the executor that owns the underlying socket.
  base::Executor& executor() { return executor_; }

  // Submit directly to the base queue. A rejected batch gets no callback. Keep
  // accepted payloads alive and immutable through completion.
  base::Status SendBatch(std::span<const base::Datagram> d,
                         base::UdpSocket::SendBatchCallback cb) {
    return socket_->SendBatch(d, std::move(cb));
  }

  // All coroutine operations borrow this socket. Keep it alive from operation
  // creation until completion or cancellation has drained. Sends also borrow
  // descriptors through submission and immutable payloads through completion.
  auto async_send(const base::Datagram& packet) {
    return socket_->async_send(packet);
  }

  auto async_send_batch(std::span<const base::Datagram> packets) {
    return socket_->async_send_batch(packets);
  }

  // Save this event before dropping the last owner. Await it after releasing
  // all socket references and before stopping the executor.
  std::shared_ptr<base::coro::Event> closed_event() const {
    return closed_event_;
  }

 private:
  // Channels use private routes and pending quotas. All socket I/O must
  // go through the public send and receive APIs.
  friend class TransportChannel;
  friend struct SharedUdpSocketTestPeer;

  // Ordered local and peer socket addresses, including ports and scope IDs.
  struct AddressPair {
    // Compare both socket addresses, including ports and scope IDs.
    bool operator==(const AddressPair&) const = default;

    // Concrete local destination, including port and IPv6 scope.
    base::SocketAddress local;
    // Remote source, including port and IPv6 scope.
    base::SocketAddress peer;
  };

  // Hash the same fields that AddressPair compares without formatting strings.
  struct AddressPairHash {
    size_t operator()(const AddressPair& addresses) const noexcept;
  };

  // Owned by a generic subscription or embedded in a channel context.
  struct PacketHandlerCallbacks {
    // Return true to consume the packet and stop dispatch.
    PacketHandler handler;
    // Optional error callback, independent of packet matching.
    ReceiveErrorHandler error_handler;
  };

  // Higher priorities run first, with ties resolved by registration order.
  struct PacketHandlerRegistration {
    // Priority zero is shared by channels and ordinary handlers.
    int priority;
    // Increasing sequence number also fences registrations made by callbacks.
    uint64_t order;
    // The caller retains the strong subscription handle.
    std::weak_ptr<const PacketHandlerCallbacks> callbacks;
  };
  // Weak entries let subscribers withdraw without a socket ownership cycle.
  using PacketHandlerList = std::vector<PacketHandlerRegistration>;

  // Capture service state before Open binds and subscribes the socket.
  SharedUdpSocket(base::Executor& executor,
                  std::shared_ptr<PendingBudget> budget);

  // Skip truncated packets and packets missing a destination. Stop at the
  // first consumer that accepts each packet.
  void DispatchPackets(base::ReceiveBatch);

  // Match only registrations older than the supplied exclusive order limit.
  bool DispatchChannel(const base::ReceivedDatagram&, uint64_t limit);

  // Notify both sets of handlers in priority and registration order.
  void DispatchError(base::Status);

  // Only one channel may own an address pair on this socket.
  base::StatusOr<ChannelId> RegisterChannel(
      const AddressPair& addresses,
      ChannelId id,
      const std::shared_ptr<const PacketHandlerCallbacks>& callbacks);
  // Detach the route immediately and retain the ID until operations drain.
  void UnregisterChannel(const AddressPair& addresses);
  void ReleaseChannelId(ChannelId id) { budget_->ids.erase(id.value); }

  std::unordered_map<AddressPair, PacketHandlerRegistration, AddressPairHash>
      channels_by_pair_;
  // Next order shared by both registration paths on the owner thread.
  uint64_t next_order_ = 0;

  // Borrowed owner thread executor. It must outlive native closure.
  base::Executor& executor_;
  // Shared queue counters and ID registry retained across channel handoff.
  std::shared_ptr<PendingBudget> budget_;
  // Sole owner of the base transport until ownership moves to its close
  // callback.
  std::unique_ptr<base::UdpSocket> socket_;
  // Address reported by the OS after binding.
  base::SocketAddress local_;
  // Signaled after the base socket has been destroyed.
  std::shared_ptr<base::coro::Event> closed_event_ =
      std::make_shared<base::coro::Event>();
  // Generic handlers only. Copy on registration during active dispatch.
  std::shared_ptr<PacketHandlerList> packet_handlers_ =
      std::make_shared<PacketHandlerList>();
};
}  // namespace p2p
