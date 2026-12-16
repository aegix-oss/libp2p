#include "p2p/core/shared_udp_socket.h"

#include <algorithm>
#include <cstring>
#include <iterator>

#include "base/logging.h"

namespace p2p {

// Keep the service budget shared across sockets. Open acquires the native
// socket separately so every later failure follows the same cleanup path.
SharedUdpSocket::SharedUdpSocket(base::Executor& executor,
                                 std::shared_ptr<PendingBudget> budget)
    : executor_(executor), budget_(std::move(budget)) {
  LOGI("SharedUdpSocket constructed");
}

// The last owner initiates shutdown on the executor thread. Waiting here
// would block the executor that must complete the close.
SharedUdpSocket::~SharedUdpSocket() {
  // Open can fail before it transfers a socket to this wrapper.
  if (!socket_) {
    LOGI("SharedUdpSocket destroyed before acquiring a UDP socket");
    return;
  }
  const auto port = local_.port();
  LOGI("SharedUdpSocket destroying: port={}, starting async close", port);
  // Save the receiver of WaitClosed before moving ownership into its callback.
  auto* raw = socket_.get();
  raw->Close();
  // The final callback owns the socket and must not access the wrapper.
  auto status = raw->WaitClosed([socket = std::move(socket_),
                                 closed_event = closed_event_,
                                 port](base::Status result) mutable {
    // Release the socket before waking waiters that may stop the executor.
    socket.reset();
    if (result.ok()) {
      LOGI("SharedUdpSocket closed: port={}", port);
    } else {
      LOGE("SharedUdpSocket close failed: port={}, error={}", port,
           result.message());
    }
    closed_event->trigger();
  });
  // Failure to register the waiter is distinct from a failed close result.
  if (!status.ok()) {
    LOGE("SharedUdpSocket WaitClosed failed: port={}, error={}", port,
         status.message());
  }
}

// Publish a socket only after binding and installing a single receive loop
// for both protocol handlers and transport channels.
base::StatusOr<SharedUdpSocket::Ptr> SharedUdpSocket::Open(
    base::Executor& e,
    base::SocketAddress addr,
    const base::SocketOptions& opts,
    std::shared_ptr<PendingBudget> budget) {
  // Channel IDs and early packet quotas must come from the owning service.
  if (!budget) {
    LOGE("SharedUdpSocket::Open rejected: missing service budget");
    return base::InvalidArgumentError("missing service budget");
  }
  Ptr s(new SharedUdpSocket(e, std::move(budget)));
  auto udp = base::UdpSocket::Open(e, opts);
  if (!udp.ok()) {
    LOGE("SharedUdpSocket open failed: {}", udp.status().ToString());
    return udp.status();
  }
  // From this point on, an early return lets the wrapper close the socket.
  s->socket_ = std::move(*udp);
  auto status = s->socket_->Bind(addr);
  if (!status.ok()) {
    LOGE("SharedUdpSocket bind failed: local={}, error={}", addr.ToString(),
         status.ToString());
    return status;
  }
  // Binding to port zero lets the OS choose the port used in channel keys.
  auto local = s->socket_->LocalAddress();
  if (!local.ok()) {
    LOGE("SharedUdpSocket local address query failed: {}",
         local.status().ToString());
    return local.status();
  }
  s->local_ = *local;
  // A wildcard bind alone cannot identify which local path received a packet.
  if ((addr.host() == base::IpAddress::Any4() ||
       addr.host() == base::IpAddress::Any6()) &&
      !s->socket_->capabilities().receive_destination) {
    LOGE("SharedUdpSocket cannot receive destination metadata for {}",
         s->local_.ToString());
    return base::FailedPreconditionError(
        "wildcard requires packet destination");
  }
  // The socket owns this subscription. A strong capture would keep the
  // wrapper alive after the last channel and candidate release it.
  std::weak_ptr<SharedUdpSocket> weak = s;
  // Lock once per batch so a callback can release the last external owner
  // without invalidating the remaining datagrams in this dispatch.
  status = s->socket_->StartReceive(
      [weak](base::ReceiveBatch b) {
        if (auto p = weak.lock()) {
          p->DispatchPackets(b);
        }
      },
      [weak](base::Status err) {
        if (auto p = weak.lock()) {
          p->DispatchError(err);
        }
      });
  if (!status.ok()) {
    LOGE("SharedUdpSocket start receive failed: local={}, error={}",
         s->local_.ToString(), status.ToString());
    return status;
  }
  LOGI("SharedUdpSocket receiving: local={}", s->local_.ToString());
  return s;
}

// The returned subscription owns the callbacks. The sorted list holds weak
// references so dropping the token also withdraws it from older snapshots
// once any in-flight references have been released.
SharedUdpSocket::Subscription SharedUdpSocket::RegisterPacketHandler(
    int priority,
    PacketHandler handler,
    ReceiveErrorHandler error_handler) {
  auto callbacks = std::make_shared<PacketHandlerCallbacks>(
      PacketHandlerCallbacks{std::move(handler), std::move(error_handler)});
  // Copy only while a packet callback is iterating the previous snapshot.
  if (packet_handlers_.use_count() > 1) {
    auto next = std::make_shared<PacketHandlerList>();
    next->reserve(packet_handlers_->size() + 1);
    std::copy_if(packet_handlers_->begin(), packet_handlers_->end(),
                 std::back_inserter(*next),
                 [](const auto& r) { return !r.callbacks.expired(); });
    packet_handlers_ = std::move(next);
  } else {
    // No active reader needs the old layout. Reuse the vector's capacity.
    std::erase_if(*packet_handlers_,
                  [](const auto& r) { return r.callbacks.expired(); });
  }
  auto& handlers = *packet_handlers_;
  // Insert after equal priorities. The shared sequence number also orders
  // these handlers relative to channels registered at priority zero.
  auto pos =
      std::upper_bound(handlers.begin(), handlers.end(), priority,
                       [](int p, const auto& r) { return p > r.priority; });
  handlers.insert(
      pos, PacketHandlerRegistration{priority, next_order_++, callbacks});
  return callbacks;
}

// Dispatch each datagram independently. A handler that claims one packet
// does not prevent later packets in the batch from reaching other handlers.
void SharedUdpSocket::DispatchPackets(base::ReceiveBatch b) {
  for (auto& d : b.packets()) {
    // Incomplete payloads or missing destination data cannot be matched safely.
    if (d.payload_truncated || d.control_truncated || !d.info.local_address) {
      // A burst of malformed datagrams must not flood the IO thread's log.
      BASE_LOG_EVERY_N_SEC(Warning, 5,
                           "SharedUdpSocket dropped datagram: port={}, "
                           "payload_truncated={}, control_truncated={}, "
                           "missing_destination={}",
                           local_.port(), d.payload_truncated,
                           d.control_truncated, !d.info.local_address);
      continue;
    }
    // A registration made by a callback first participates in the next packet.
    const auto limit = next_order_;
    if (packet_handlers_->empty()) {
      // With no generic handlers, skip snapshot bookkeeping entirely.
      DispatchChannel(d, limit);
      continue;
    }
    // Pin the list layout and check each subscription when its turn comes.
    auto snapshot = packet_handlers_;
    bool expired = false;
    bool consumed = false;
    bool checked_channels = false;
    for (const auto& r : *snapshot) {
      auto callbacks = r.callbacks.lock();
      if (!callbacks) {
        expired = true;
        continue;
      }
      // Merge the matching channel at its original priority-zero position.
      if (r.priority <= 0 && !checked_channels) {
        // At priority zero only earlier channels are eligible. Before the
        // first negative priority, check all remaining channels once.
        checked_channels = r.priority < 0;
        if (DispatchChannel(d, checked_channels ? limit : r.order)) {
          consumed = true;
          break;
        }
      }
      if (callbacks->handler(d)) {
        consumed = true;
        break;
      }
    }
    // A channel may follow the last live handler of equal or higher priority.
    if (!consumed && !checked_channels) {
      DispatchChannel(d, limit);
    }
    // Avoid scanning expired registrations after a probe round ends.
    // An outer dispatch may still be traversing the same snapshot.
    // The two expected owners are this local snapshot and the socket.
    if (expired && snapshot == packet_handlers_ && snapshot.use_count() == 2) {
      std::erase_if(*snapshot,
                    [](const auto& r) { return r.callbacks.expired(); });
    }
  }
}

base::StatusOr<ChannelId> SharedUdpSocket::RegisterChannel(
    const AddressPair& addresses,
    ChannelId id,
    const std::shared_ptr<const PacketHandlerCallbacks>& callbacks) {
  if (channels_by_pair_.contains(addresses)) {
    LOGE("TransportChannel address pair conflict: id={}, local={}, peer={}",
         id.value, addresses.local.ToString(), addresses.peer.ToString());
    return base::InvalidArgumentError("address pair conflict");
  }
  // Check conflicts before reserving an ID across all sockets of the service.
  auto& b = *budget_;
  if (!id) {
    while (!b.next || !b.ids.insert(b.next).second) {
      ++b.next;
    }
    id.value = b.next++;
  } else if (!b.ids.insert(id.value).second) {
    LOGE("TransportChannel duplicate id={}", id.value);
    return base::InvalidArgumentError("duplicate id");
  }
  channels_by_pair_.emplace(
      addresses, PacketHandlerRegistration{0, next_order_++, callbacks});
  return id;
}

void SharedUdpSocket::UnregisterChannel(const AddressPair& addresses) {
  channels_by_pair_.erase(addresses);
}

// Match both ends of the path. The exclusive order limit preserves the
// position of the channel among handlers eligible for this datagram.
bool SharedUdpSocket::DispatchChannel(const base::ReceivedDatagram& d,
                                      uint64_t limit) {
  if (channels_by_pair_.empty()) {
    return false;
  }
  const AddressPair addresses{*d.info.local_address, d.peer};
  auto it = channels_by_pair_.begin();
  if (channels_by_pair_.size() == 1) {
    // A single peer needs only one comparison, including for IPv6.
    if (it->first != addresses) {
      return false;
    }
  } else {
    it = channels_by_pair_.find(addresses);
    if (it == channels_by_pair_.end()) {
      return false;
    }
  }
  const auto& registration = it->second;
  if (registration.order >= limit) {
    return false;
  }
  // Pin the callback before it can remove its route or rehash the map.
  auto callbacks = registration.callbacks.lock();
  return callbacks && callbacks->handler(d);
}

// A receive error applies to the whole socket. Notify each live subscriber
// in dispatch order even if an earlier subscriber handled the error.
void SharedUdpSocket::DispatchError(base::Status err) {
  LOGE("SharedUdpSocket receive failed: port={}, error={}", local_.port(),
       err.ToString());
  // Errors are rare. Merge weak snapshots here instead of scanning every
  // channel on each successful receive. Callbacks can close other channels.
  auto snapshot = *packet_handlers_;
  snapshot.reserve(snapshot.size() + channels_by_pair_.size());
  for (const auto& [addresses, registration] : channels_by_pair_) {
    snapshot.push_back(registration);
  }
  std::sort(snapshot.begin(), snapshot.end(), [](const auto& a, const auto& b) {
    return a.priority != b.priority ? a.priority > b.priority
                                    : a.order < b.order;
  });
  // An earlier callback may have detached the next subscriber.
  for (const auto& r : snapshot) {
    if (auto callbacks = r.callbacks.lock();
        callbacks && callbacks->error_handler) {
      callbacks->error_handler(err);
    }
  }
}

// Hash the ordered local and peer addresses without formatting strings.
// The map still checks full address equality when hashes collide.
size_t SharedUdpSocket::AddressPairHash::operator()(
    const AddressPair& addresses) const noexcept {
  size_t hash = 0;
  auto mix = [&](uint32_t word) {
    hash ^= word + 0x9e3779b9u + (hash << 6) + (hash >> 2);
  };
  auto add = [&](const base::SocketAddress& address) {
    const auto& ip = address.host();
    mix(ip.family());
    if (ip.IsInitialized()) {
      const int length = ip.IsIPv4() ? 4 : 16;
      for (int i = 0; i < length; i += 4) {
        uint32_t word;
        // The IP bytes need not be aligned for a 32-bit load.
        std::memcpy(&word, ip.data() + i, sizeof(word));
        mix(word);
      }
    }
    // Include the scope to distinguish identical link-local IPs on different
    // interfaces.
    mix(address.scope_id());
    mix(address.port());
  };
  add(addresses.local);
  add(addresses.peer);
  // Fold high address bits into the bucket index even for fixed peer ports.
  hash ^= hash >> 16;
  hash *= 0x85ebca6bu;
  hash ^= hash >> 13;
  return hash;
}

}  // namespace p2p
