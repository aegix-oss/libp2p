#include "p2p/core/transport_channel.h"

#include <algorithm>
#include <iterator>
#include <utility>

#include "base/logging.h"

namespace p2p {

namespace coro = base::coro;

using Address = base::SocketAddress;
using Batch = std::span<const base::Datagram>;

TransportChannel::TransportChannel(std::shared_ptr<Context> context)
    : context_(std::move(context)) {
  LOGI("TransportChannel constructed: id={}, local={}, peer={}, classified={}",
       context_->opts.id.value, context_->local.ToString(),
       context_->peer.ToString(), bool(context_->opts.classifier));
}

TransportChannel::~TransportChannel() {
  LOGI("TransportChannel destroying: id={}", context_->opts.id.value);
  context_->Close();
}

base::StatusOr<std::unique_ptr<TransportChannel>> TransportChannel::Create(
    SharedUdpSocket::Ptr io,
    Address local,
    Address peer,
    ChannelOptions opts) {
  auto any = [](Address a) {
    return !a.host().IsInitialized() || !a.port() ||
           a.host() == base::IpAddress::Any4() ||
           a.host() == base::IpAddress::Any6();
  };
  if (!io || any(peer) || any(local) ||
      local.host().family() != peer.host().family() ||
      io->local().host().family() != local.host().family() ||
      local.port() != io->local().port() ||
      (!any(io->local()) && local != io->local()) ||
      (opts.classifier && (!opts.id || !*opts.classifier))) {
    LOGE(
        "TransportChannel create rejected: invalid path or classifier, "
        "id={}, local={}, peer={}",
        opts.id.value, local.ToString(), peer.ToString());
    return base::InvalidArgumentError("invalid path or classifier");
  }
  SharedUdpSocket::AddressPair addresses{local, peer};
  auto group = io->channels_by_pair_.find(addresses);
  if (group != io->channels_by_pair_.end() &&
      (!opts.classifier ||
       group->second.front().classifier_identity != opts.classifier.get())) {
    LOGE("TransportChannel address pair conflict: id={}, local={}, peer={}",
         opts.id.value, local.ToString(), peer.ToString());
    return base::InvalidArgumentError("address pair conflict");
  }
  auto& b = *io->budget_;
  if (!opts.id) {
    while (!b.next || !b.ids.insert(b.next).second) {
      ++b.next;
    }
    opts.id.value = b.next++;
  } else if (!b.ids.insert(opts.id.value).second) {
    LOGE("TransportChannel duplicate id={}", opts.id.value);
    return base::InvalidArgumentError("duplicate id");
  }
  auto s = std::make_shared<Context>();
  s->io = io;
  s->local = local;
  s->peer = peer;
  s->opts = opts;
  s->requires_source = io->local() != local;
  // The socket stores weak aliases to members of this fixed-address context.
  // Locking either alias pins the context even if a callback deletes the
  // handle.
  s->handler.handler = [p = s.get()](auto& d) { return p->DispatchPacket(d); };
  s->handler.error_handler = [p = s.get()](auto err) {
    if (auto c = p->callbacks) {
      Context::Guard guard(*p);
      c->error(std::move(err));
    }
  };
  SharedUdpSocket::Subscription subscription(s, &s->handler);
  std::shared_ptr<const SharedUdpSocket::PacketHandler> delivery;
  if (opts.classifier) {
    s->deliver_packet = [p = s.get()](auto& d) { return p->Deliver(d); };
    delivery = {s, &s->deliver_packet};
  }
  if (group == io->channels_by_pair_.end()) {
    group = io->channels_by_pair_.try_emplace(addresses).first;
  }
  auto& channels = group->second;
  channels.push_back({&group->first,
                      opts.classifier.get(),
                      {0, io->next_order_++, subscription},
                      delivery});
  io->channel_entries_.emplace(opts.id.value, std::prev(channels.end()));
  return std::unique_ptr<TransportChannel>(new TransportChannel(std::move(s)));
}

ChannelId TransportChannel::id() const {
  return context_->opts.id;
}

Address TransportChannel::local_address() const {
  return context_->local;
}

Address TransportChannel::remote_address() const {
  return context_->peer;
}

base::Status TransportChannel::StartReceive(ReceiveCallback r,
                                            ReceiveErrorCallback e) {
  auto s = context_;
  if (!r || !e || s->callbacks || s->closing) {
    LOGE(
        "TransportChannel start receive rejected: id={}, missing_callback={}, "
        "already_receiving={}, closing={}",
        s->opts.id.value, !r || !e, bool(s->callbacks), s->closing);
    return base::FailedPreconditionError("invalid subscription");
  }
  s->callbacks = std::make_shared<Context::Callbacks>(
      Context::Callbacks{std::move(r), std::move(e)});
  s->started = true;
  LOGI("TransportChannel receiving: id={}, queued_packets={}, queued_bytes={}",
       s->opts.id.value, s->queue.size() - s->head, s->bytes);
  Context::Guard guard(*s);
  while (!s->queue.empty()) {
    auto item = s->Pop();
    item.packet.payload = item.bytes;
    if (auto c = s->callbacks) {
      c->receive(base::ReceiveBatch({&item.packet, 1}));
    }
  }
  return base::Status();
}

void TransportChannel::StopReceive() {
  if (!context_->callbacks) {
    return;
  }
  LOGI("TransportChannel receive stopped: id={}", context_->opts.id.value);
  context_->callbacks.reset();
}

base::Status TransportChannel::SendBatch(Batch d, SendBatchCallback cb) {
  auto s = context_;
  auto st = s->Validate(d);
  if (!st.ok()) {
    return st;
  }
  if (!cb) {
    BASE_LOG_EVERY_N_SEC(Error, 5,
                         "TransportChannel missing send completion: id={}",
                         s->opts.id.value);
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
                               s->opts.id.value, result.status.ToString());
        }
        cb(std::move(result));
      });
  if (!st.ok()) {
    --s->active;
    BASE_LOG_EVERY_N_SEC(Error, 5,
                         "TransportChannel send rejected: id={}, error={}",
                         s->opts.id.value, st.ToString());
  }
  return st;
}

coro::Task<base::SendBatchResult> TransportChannel::async_send_batch(Batch d) {
  return Context::Send(context_, d);
}

coro::Task<void> TransportChannel::async_close() {
  return Context::Wait(context_);
}

void TransportChannel::Context::Finish() {
  if (closing && !active && io) {
    io->budget_->ids.erase(opts.id.value);
    io.reset();
    LOGI("TransportChannel closed: id={}", opts.id.value);
    done.trigger();
  }
}

TransportChannel::Context::Early TransportChannel::Context::Pop() {
  auto item = std::move(queue[head++]);
  if (head == queue.size()) {
    // Once reception starts, the channel will never enqueue another packet.
    std::vector<Early>().swap(queue);
    head = 0;
  }
  auto& b = *io->budget_;
  bytes -= item.bytes.size();
  b.bytes -= item.bytes.size();
  --b.packets;
  return item;
}

void TransportChannel::Context::Close() {
  if (closing) {
    return;
  }
  closing = true;
  LOGI("TransportChannel closing: id={}, active={}, queued_packets={}",
       opts.id.value, active, queue.size() - head);
  callbacks.reset();
  auto entry = io->channel_entries_.find(opts.id.value);
  auto group = io->channels_by_pair_.find({local, peer});
  group->second.erase(entry->second);
  io->channel_entries_.erase(entry);
  if (group->second.empty()) {
    io->channels_by_pair_.erase(group);
  }
  if (!queue.empty()) {
    auto& b = *io->budget_;
    b.packets -= queue.size() - head;
    b.bytes -= bytes;
    bytes = 0;
    std::vector<Early>().swap(queue);
    head = 0;
  }
  Finish();
}

coro::Task<void> TransportChannel::Context::Wait(std::shared_ptr<Context> s) {
  s->Close();
  co_await s->done;
}

bool TransportChannel::Context::DispatchPacket(
    const base::ReceivedDatagram& d) {
  // DispatchChannel has already matched the local and peer addresses.
  if (!opts.classifier) {
    return Deliver(d);
  }
  Guard g(*this);
  // Classify once for the whole address pair. A missing or out-of-group
  // ID consumes the packet here so another channel cannot claim it.
  auto id = (*opts.classifier)(d);
  if (!id) {
    return true;
  }
  if (id.value == opts.id.value) {
    return Deliver(d);
  }
  auto it = io->channel_entries_.find(id.value);
  if (it != io->channel_entries_.end()) {
    const auto& target = *it->second;
    if (target.addresses->local == local && target.addresses->peer == peer &&
        target.classifier_identity == opts.classifier.get()) {
      // The callback can close the selected channel and erase this node.
      if (auto deliver = target.deliver_packet.lock()) {
        (*deliver)(d);
      }
    }
  }
  return true;
}

bool TransportChannel::Context::Deliver(const base::ReceivedDatagram& d) {
  if (auto c = callbacks) {
    Guard g(*this);
    c->receive(base::ReceiveBatch({&d, 1}));
  } else if (!started && !closing) {
    // Only the first subscription gap needs owned storage. After an
    // explicit StopReceive, packets are dropped until reception resumes.
    auto& b = *io->budget_;
    auto n = d.payload.size();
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
                           opts.id.value, n, queue.size(), bytes, b.packets,
                           b.bytes);
    }
  }
  return true;
}

base::Status TransportChannel::Context::Validate(Batch packets) {
  if (closing) {
    BASE_LOG_EVERY_N_SEC(Error, 5, "TransportChannel send after close: id={}",
                         opts.id.value);
    return base::FailedPreconditionError("channel closed");
  }
  for (auto& d : packets) {
    if (d.peer != peer || d.interface_index ||
        (d.source_address && *d.source_address != local.host()) ||
        (requires_source && !d.source_address)) {
      BASE_LOG_EVERY_N_SEC(Error, 5,
                           "TransportChannel invalid send path: id={}, "
                           "local={}, expected_peer={}, actual_peer={}",
                           opts.id.value, local.ToString(), peer.ToString(),
                           d.peer.ToString());
      return base::InvalidArgumentError("wrong path");
    }
  }
  return base::Status();
}

coro::Task<base::SendBatchResult> TransportChannel::Context::Send(
    std::shared_ptr<Context> s,
    Batch packets) {
  auto st = s->Validate(packets);
  if (!st.ok()) {
    co_return base::SendBatchResult{st, {}};
  }
  Guard g(*s);
  auto result = co_await s->io->socket_->async_send_batch(packets);
  if (!result.status.ok()) {
    BASE_LOG_EVERY_N_SEC(Error, 5,
                         "TransportChannel async send failed: id={}, error={}",
                         s->opts.id.value, result.status.ToString());
  }
  co_return result;
}

TransportChannel::Context::Guard::Guard(Context& owner) : context(owner) {
  ++context.active;
}

TransportChannel::Context::Guard::~Guard() {
  --context.active;
  context.Finish();
}

}  // namespace p2p
