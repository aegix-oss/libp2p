#include "p2p/core/transport_channel.h"

#include <algorithm>
#include <utility>

#include "base/logging.h"

namespace p2p {

namespace coro = base::coro;

using Address = base::SocketAddress;
using Batch = std::span<const base::Datagram>;

// Create registers the path before handing the caller its sole channel handle.
// Pending operations can retain the same context independently of the handle.
TransportChannel::TransportChannel(std::shared_ptr<Context> context)
    : context_(std::move(context)) {
  LOGI("TransportChannel constructed: id={}, local={}, peer={}",
       context_->id.value, context_->local.ToString(),
       context_->peer.ToString());
}

// Detach immediately. Accepted sends may still hold the context and finish
// after the handle is gone.
TransportChannel::~TransportChannel() {
  LOGI("TransportChannel destroying: id={}", context_->id.value);
  context_->Close();
}

// Prepare callbacks before publishing the route on the owner thread.
base::StatusOr<std::unique_ptr<TransportChannel>> TransportChannel::Create(
    SharedUdpSocket::Ptr io,
    Address local,
    Address peer,
    ChannelId requested_id) {
  // The underlying socket may bind a wildcard, but a channel always names
  // one concrete local address and one peer.
  auto any = [](Address a) {
    return !a.host().IsInitialized() || !a.port() ||
           a.host() == base::IpAddress::Any4() ||
           a.host() == base::IpAddress::Any6();
  };
  // A concrete bind fixes both local IP and port. A wildcard fixes the port
  // and address family.
  if (!io || any(peer) || any(local) ||
      local.host().family() != peer.host().family() ||
      io->local().host().family() != local.host().family() ||
      local.port() != io->local().port() ||
      (!any(io->local()) && local != io->local())) {
    LOGE(
        "TransportChannel create rejected: invalid path, id={}, local={}, "
        "peer={}",
        requested_id.value, local.ToString(), peer.ToString());
    return base::InvalidArgumentError("invalid path");
  }
  auto s = std::make_shared<Context>();
  s->io = io;
  s->local = local;
  s->peer = peer;
  // Cache the bind decision once instead of comparing addresses on every send.
  s->requires_source = io->local() != local;
  // Locking the socket's weak alias pins this context during delivery.
  s->packet_callbacks.handler = [p = s.get()](auto& d) { return p->Deliver(d); };
  s->packet_callbacks.error_handler = [p = s.get()](auto err) {
    // An earlier error callback may have already closed this channel.
    if (auto c = p->callbacks) {
      Context::Guard guard(*p);
      c->error(std::move(err));
    }
  };
  auto id = io->RegisterChannel({local, peer}, requested_id,
                                {s, &s->packet_callbacks});
  if (!id.ok()) {
    return id.status();
  }
  s->id = *id;
  return std::unique_ptr<TransportChannel>(new TransportChannel(std::move(s)));
}

// Both automatic and caller-supplied IDs are finalized during Create.
ChannelId TransportChannel::id() const {
  return context_->id;
}

// Report the concrete path IP even when the shared socket binds a wildcard.
Address TransportChannel::local_address() const {
  return context_->local;
}

// Return the peer used for both inbound matching and outbound validation.
Address TransportChannel::remote_address() const {
  return context_->peer;
}

// The first subscription drains early packets synchronously. Keep a local
// context reference because a callback can destroy the channel handle.
base::Status TransportChannel::StartReceive(ReceiveCallback r,
                                            ReceiveErrorCallback e) {
  auto s = context_;
  if (!r || !e || s->callbacks || s->closing) {
    LOGE(
        "TransportChannel start receive rejected: id={}, missing_callback={}, "
        "already_receiving={}, closing={}",
        s->id.value, !r || !e, bool(s->callbacks), s->closing);
    return base::FailedPreconditionError("invalid subscription");
  }
  // Install both callbacks before replay so a nested receive sees the same
  // subscription. Once started, the channel never buffers another early packet.
  s->callbacks = std::make_shared<Context::Callbacks>(
      Context::Callbacks{std::move(r), std::move(e)});
  s->started = true;
  LOGI("TransportChannel receiving: id={}, queued_packets={}, queued_bytes={}",
       s->id.value, s->queue.size() - s->head, s->bytes);
  Context::Guard guard(*s);
  while (!s->queue.empty()) {
    // Move ownership out before calling user code. A nested close can
    // release the rest of the queue while this payload is still in use.
    auto item = s->Pop();
    item.packet.payload = item.bytes;
    // Recheck after each callback because it may stop or restart reception.
    if (auto c = s->callbacks) {
      c->receive(base::ReceiveBatch({&item.packet, 1}));
    }
  }
  return base::Status();
}

// Remove only the application callbacks. Keep the path registered so packets
// received during the pause are consumed without entering the early queue.
void TransportChannel::StopReceive() {
  if (!context_->callbacks) {
    return;
  }
  LOGI("TransportChannel receive stopped: id={}", context_->id.value);
  context_->callbacks.reset();
}

// Validate the entire batch before handing any packet to the shared socket.
// The completion holds the context, while the caller owns the payloads.
base::Status TransportChannel::SendBatch(Batch d, SendBatchCallback cb) {
  auto s = context_;
  auto st = s->Validate(d);
  if (!st.ok()) {
    return st;
  }
  if (!cb) {
    BASE_LOG_EVERY_N_SEC(Error, 5,
                         "TransportChannel missing send completion: id={}",
                         s->id.value);
    return base::InvalidArgumentError("missing completion");
  }
  // Reserve one active operation before submission. Rejected batches never
  // invoke the callback, so their reservation must be rolled back below.
  ++s->active;
  st = s->io->SendBatch(
      d, [s, cb = std::move(cb)](base::SendBatchResult result) mutable {
        // Transfer the reservation to the callback guard without letting the
        // active count reach zero while the completion is still running.
        Context::Guard guard(*s);
        --s->active;
        if (!result.status.ok()) {
          BASE_LOG_EVERY_N_SEC(Error, 5,
                               "TransportChannel send failed: id={}, error={}",
                               s->id.value, result.status.ToString());
        }
        cb(std::move(result));
      });
  if (!st.ok()) {
    --s->active;
    BASE_LOG_EVERY_N_SEC(Error, 5,
                         "TransportChannel send rejected: id={}, error={}",
                         s->id.value, st.ToString());
  }
  return st;
}

// Copy the context into the coroutine frame now so the task can start after
// the caller releases the handle. The batch remains a borrowed view.
coro::Task<base::SendBatchResult> TransportChannel::async_send_batch(Batch d) {
  return Context::Send(context_, d);
}

// The task owns the context while waiting for this channel to close. Other
// channels may continue to use the same socket.
coro::Task<void> TransportChannel::async_close() {
  return Context::Wait(context_);
}

// Close and the last guard can both reach this point. Resetting io prevents
// a second release of the ID or a second notification to waiters.
void TransportChannel::Context::Finish() {
  if (closing && !active && io) {
    io->ReleaseChannelId(id);
    io.reset();
    LOGI("TransportChannel closed: id={}", id.value);
    // Waiters may resume immediately. Finish all cleanup before signaling.
    done.trigger();
  }
}

// Advance the shared cursor before replay so a nested StartReceive continues
// with the next unread packet. The returned item owns its payload.
TransportChannel::Context::Early TransportChannel::Context::Pop() {
  auto item = std::move(queue[head++]);
  if (head == queue.size()) {
    // Once reception starts, the channel will never enqueue another packet.
    std::vector<Early>().swap(queue);
    head = 0;
  }
  // Refund both quotas before a callback can enqueue data on another channel.
  auto& b = *io->budget_;
  bytes -= item.bytes.size();
  b.bytes -= item.bytes.size();
  --b.packets;
  return item;
}

// Stop accepting work once, whether shutdown starts in async_close or in
// the destructor. Active operations keep the ID reserved until Finish.
void TransportChannel::Context::Close() {
  if (closing) {
    return;
  }
  closing = true;
  LOGI("TransportChannel closing: id={}, active={}, queued_packets={}",
       id.value, active, queue.size() - head);
  callbacks.reset();
  io->UnregisterChannel({local, peer});
  if (!queue.empty()) {
    // Pop already refunded the prefix. Return only unread packets and
    // their remaining bytes, including when close interrupts replay.
    auto& b = *io->budget_;
    b.packets -= queue.size() - head;
    b.bytes -= bytes;
    bytes = 0;
    std::vector<Early>().swap(queue);
    head = 0;
  }
  Finish();
}

// Close can finish synchronously or defer notification to the last guard.
// The event also covers repeated waits after shutdown.
coro::Task<void> TransportChannel::Context::Wait(std::shared_ptr<Context> s) {
  s->Close();
  co_await s->done;
}

// An active receiver borrows the payload for this call only. Hold a local
// callback reference so StopReceive cannot destroy the running callback.
bool TransportChannel::Context::Deliver(const base::ReceivedDatagram& d) {
  if (auto c = callbacks) {
    Guard g(*this);
    c->receive(base::ReceiveBatch({&d, 1}));
  } else if (!started && !closing) {
    // Only the first subscription gap needs owned storage. After an
    // explicit StopReceive, packets are dropped until reception resumes.
    auto& b = *io->budget_;
    auto n = d.payload.size();
    // Empty datagrams still occupy a slot. Check packet and byte limits
    // at both channel and service scope before copying any payload.
    if (queue.size() < b.channel_packets && b.packets < b.total_packets &&
        bytes + n <= b.channel_bytes && b.bytes + n <= b.total_bytes) {
      // Grow metadata geometrically without preallocating the full quota.
      if (queue.size() == queue.capacity()) {
        const size_t capacity = queue.empty() ? 4 : queue.size() * 2;
        queue.reserve(std::min(capacity, b.channel_packets));
      }
      queue.push_back({d, {d.payload.begin(), d.payload.end()}});
      // Discard the borrowed view. StartReceive rebuilds it from owned bytes.
      queue.back().packet.payload = {};
      bytes += n;
      b.bytes += n;
      ++b.packets;
    } else {
      BASE_LOG_EVERY_N_SEC(Warning, 5,
                           "TransportChannel early packet dropped: id={}, "
                           "size={}, channel_packets={}, channel_bytes={}, "
                           "total_packets={}, total_bytes={}",
                           id.value, n, queue.size(), bytes, b.packets,
                           b.bytes);
    }
  }
  return true;
}

// The callback and coroutine send paths enforce identical path constraints.
// Reject the first mismatch before submission to avoid partial sends.
base::Status TransportChannel::Context::Validate(Batch packets) {
  if (closing) {
    BASE_LOG_EVERY_N_SEC(Error, 5, "TransportChannel send after close: id={}",
                         id.value);
    return base::FailedPreconditionError("channel closed");
  }
  // A wildcard bind requires the channel's source IP on every packet.
  // An interface override could steer traffic away from the selected path.
  for (auto& d : packets) {
    if (d.peer != peer || d.interface_index ||
        (d.source_address && *d.source_address != local.host()) ||
        (requires_source && !d.source_address)) {
      BASE_LOG_EVERY_N_SEC(Error, 5,
                           "TransportChannel invalid send path: id={}, "
                           "local={}, expected_peer={}, actual_peer={}",
                           id.value, local.ToString(), peer.ToString(),
                           d.peer.ToString());
      return base::InvalidArgumentError("wrong path");
    }
  }
  return base::Status();
}

// Validate when the coroutine starts because the channel may have closed
// since task creation. A rejected batch has no per-packet completions.
coro::Task<base::SendBatchResult> TransportChannel::Context::Send(
    std::shared_ptr<Context> s,
    Batch packets) {
  auto st = s->Validate(packets);
  if (!st.ok()) {
    co_return base::SendBatchResult{st, {}};
  }
  // Keep the operation active across suspension until the send unwinds.
  Guard g(*s);
  auto result = co_await s->io->socket_->async_send_batch(packets);
  if (!result.status.ok()) {
    BASE_LOG_EVERY_N_SEC(Error, 5,
                         "TransportChannel async send failed: id={}, error={}",
                         s->id.value, result.status.ToString());
  }
  co_return result;
}

// Count active scopes separately from shared ownership. An idle handle may
// outlive a completed close without keeping its channel ID reserved.
TransportChannel::Context::Guard::Guard(Context& owner) : context(owner) {
  ++context.active;
}

// Recheck deferred shutdown on every exit, including coroutine cancellation.
TransportChannel::Context::Guard::~Guard() {
  --context.active;
  context.Finish();
}

}  // namespace p2p
