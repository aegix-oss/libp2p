#pragma once

#include <memory>
#include <span>
#include <vector>

#include "base/coroutine/coroutine.h"
#include "p2p/core/channel_options.h"
#include "p2p/core/shared_udp_socket.h"

namespace p2p {

// All operations and destruction are confined to the socket owner thread.
class TransportChannel final {
 private:
  friend struct TransportChannelTestPeer;

  struct Context;

  // Only Create constructs a handle after registering the channel.
  explicit TransportChannel(std::shared_ptr<Context> context);

 public:
  // Consume a borrowed batch synchronously. Copy any payload needed later.
  using ReceiveCallback = base::UdpSocket::ReceiveCallback;
  // Report receive errors from the underlying socket while subscribed.
  using ReceiveErrorCallback = base::UdpSocket::ReceiveErrorCallback;
  // Receive the final batch status and per-packet results in submission order.
  using SendBatchCallback = base::UdpSocket::SendBatchCallback;

  // Request closure without blocking. Await async_close() before destruction
  // when the caller needs confirmation that all operations have finished.
  ~TransportChannel();

  // Transfer ownership by moving the unique_ptr rather than copying a channel.
  TransportChannel(const TransportChannel&) = delete;

  // Register an already validated path and return its sole channel handle.
  // Both endpoints must be concrete and match the socket family. The local
  // port must match the bound port. Reject duplicate IDs and path conflicts.
  static base::StatusOr<std::unique_ptr<TransportChannel>> Create(
      SharedUdpSocket::Ptr,
      base::SocketAddress local,
      base::SocketAddress remote,
      ChannelOptions = {});

  // Return the assigned ID, including an ID allocated by Create.
  ChannelId id() const;

  // Return the concrete local path endpoint, even for a wildcard bind.
  base::SocketAddress local_address() const;

  // Return the only peer endpoint accepted for this channel.
  base::SocketAddress remote_address() const;

  // Install both callbacks. The first call may deliver queued packets before
  // returning. A second active subscription or a closing channel is rejected.
  base::Status StartReceive(ReceiveCallback, ReceiveErrorCallback);

  // Detach only this channel's callbacks. Packets received while stopped are
  // not queued for the next subscription.
  void StopReceive();

  // Check the peer and source before submitting to the base queue. For
  // wildcard binds set source_address to the local path IP. Do not override
  // the interface. Rejection skips the callback. On acceptance keep payloads
  // unchanged until the single final callback.
  base::Status SendBatch(std::span<const base::Datagram>, SendBatchCallback);

  // Apply the same path checks as SendBatch. Keep descriptors and payloads
  // alive until the awaited operation finishes, including cancellation.
  base::coro::Task<base::SendBatchResult> async_send_batch(
      std::span<const base::Datagram>);

  // Unregister this channel and wait for accepted sends and active callbacks.
  // Other users of the shared socket remain connected.
  base::coro::Task<void> async_close();

 private:
  // Per-channel resources retained by pending operations after handle release.
  struct Context {
    struct Early;

    // Release the channel ID and socket once all active operations finish.
    void Finish();

    // Remove one buffered datagram and refund both receive quotas.
    Early Pop();

    // Detach subscriptions, remove both indexes and discard buffered packets.
    void Close();

    // Keep the context alive while awaiting the channel's completion event.
    static base::coro::Task<void> Wait(std::shared_ptr<Context> s);

    // Dispatch a matched packet directly or select a channel by classifier.
    bool DispatchPacket(const base::ReceivedDatagram& d);

    // Deliver synchronously or buffer until the first receive subscription.
    bool Deliver(const base::ReceivedDatagram& d);

    // Reject sends on a closed channel or a different network path.
    base::Status Validate(std::span<const base::Datagram> packets);

    // Retain the channel across suspension while the caller owns the payload.
    static base::coro::Task<base::SendBatchResult> Send(
        std::shared_ptr<Context> s,
        std::span<const base::Datagram> packets);

    // Count an operation until its callback or coroutine leaves scope.
    struct Guard {
      explicit Guard(Context& owner);

      ~Guard();

      // Borrow the context held by the operation.
      Context& context;
    };

    // Keep both callbacks alive if a receiver detaches during delivery.
    struct Callbacks {
      // Receive a borrowed view of the current packet.
      ReceiveCallback receive;
      // Report socket-wide receive failures.
      ReceiveErrorCallback error;
    };

    // Own a datagram received before the first StartReceive call.
    struct Early {
      // Metadata with the borrowed payload view cleared while queued.
      base::ReceivedDatagram packet;
      // Payload storage used to rebuild the view during delivery.
      std::vector<std::byte> bytes;
    };

    // Hold the socket until the last active operation completes.
    SharedUdpSocket::Ptr io;
    // Concrete local address for this path.
    base::SocketAddress local;
    // Only remote address accepted on this path.
    base::SocketAddress peer;
    // Assigned channel ID and optional shared classifier.
    ChannelOptions opts;
    // Both handlers are addressed through aliases of the owning Context.
    SharedUdpSocket::PacketHandlerEntry handler{};
    // Bypass classification when another channel selects this ID.
    SharedUdpSocket::PacketHandler deliver_packet;
    // Application callbacks, empty before StartReceive or after StopReceive.
    std::shared_ptr<Callbacks> callbacks;
    // Append until the first StartReceive, then drain without shifting entries.
    std::vector<Early> queue;
    // Next unread packet, shared by nested StartReceive calls.
    size_t head = 0;
    // Payload bytes charged to this channel's receive quota.
    size_t bytes = 0;
    // Active callbacks and sends that prevent final release.
    size_t active = 0;
    // Wildcard binds require an explicit source on every outgoing packet.
    bool requires_source = false;
    // Remains true after StopReceive to prevent buffering during a pause.
    bool started = false;
    // Set once to reject new work and make Close idempotent.
    bool closing = false;
    // Signaled after releasing the channel ID and socket reference.
    base::coro::Event done;
  };

  // Retain the channel context for the lifetime of this handle.
  std::shared_ptr<Context> context_;
};

}  // namespace p2p
