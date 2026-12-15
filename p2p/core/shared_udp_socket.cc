#include "p2p/core/shared_udp_socket.h"

#include <algorithm>
#include <cstring>
#include <iterator>

#include "base/logging.h"

namespace p2p {

SharedUdpSocket::SharedUdpSocket(base::Executor& executor,
                                 std::shared_ptr<PendingBudget> budget)
    : executor_(executor), budget_(std::move(budget)) {
  LOGI("SharedUdpSocket constructed");
}

SharedUdpSocket::~SharedUdpSocket() {
  if (!socket_) {
    LOGI("SharedUdpSocket destroyed before acquiring a UDP socket");
    return;
  }
  const auto port = local_.port();
  LOGI("SharedUdpSocket destroying: port={}, starting async close", port);
  auto* raw = socket_.get();
  raw->Close();
  // The final callback owns the socket and must not access the wrapper.
  auto status = raw->WaitClosed([socket = std::move(socket_),
                                 closed_event = closed_event_,
                                 port](base::Status result) mutable {
    socket.reset();
    if (result.ok()) {
      LOGI("SharedUdpSocket closed: port={}", port);
    } else {
      LOGE("SharedUdpSocket close failed: port={}, error={}", port,
           result.message());
    }
    closed_event->trigger();
  });
  if (!status.ok()) {
    LOGE("SharedUdpSocket WaitClosed failed: port={}, error={}", port,
         status.message());
  }
}

base::StatusOr<SharedUdpSocket::Ptr> SharedUdpSocket::Open(
    base::Executor& e,
    base::SocketAddress addr,
    const base::SocketOptions& opts,
    std::shared_ptr<PendingBudget> budget) {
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
  s->socket_ = std::move(*udp);
  auto status = s->socket_->Bind(addr);
  if (!status.ok()) {
    LOGE("SharedUdpSocket bind failed: local={}, error={}", addr.ToString(),
         status.ToString());
    return status;
  }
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

SharedUdpSocket::Subscription SharedUdpSocket::RegisterPacketHandler(
    int priority,
    PacketHandler handler,
    ReceiveErrorHandler error_handler) {
  auto entry = std::make_shared<PacketHandlerEntry>(PacketHandlerEntry{
      priority, std::move(handler), std::move(error_handler)});
  // Copy only while a packet callback is iterating the previous snapshot.
  if (packet_handlers_.use_count() > 1) {
    auto next = std::make_shared<PacketHandlerList>();
    next->reserve(packet_handlers_->size() + 1);
    std::copy_if(packet_handlers_->begin(), packet_handlers_->end(),
                 std::back_inserter(*next),
                 [](const auto& r) { return !r.entry.expired(); });
    packet_handlers_ = std::move(next);
  } else {
    std::erase_if(*packet_handlers_,
                  [](const auto& r) { return r.entry.expired(); });
  }
  auto& handlers = *packet_handlers_;
  auto pos =
      std::upper_bound(handlers.begin(), handlers.end(), priority,
                       [](int p, const auto& r) { return p > r.priority; });
  handlers.insert(pos, PacketHandlerSlot{priority, next_order_++, entry});
  return entry;
}

void SharedUdpSocket::DispatchPackets(base::ReceiveBatch b) {
  for (auto& d : b.packets()) {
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
      DispatchChannel(d, limit);
      continue;
    }
    auto snapshot = packet_handlers_;
    bool expired = false;
    bool consumed = false;
    bool checked_channels = false;
    for (const auto& r : *snapshot) {
      auto entry = r.entry.lock();
      if (!entry) {
        expired = true;
        continue;
      }
      // Merge the matching channel at its original priority-zero position.
      if (r.priority <= 0 && !checked_channels) {
        checked_channels = r.priority < 0;
        if (DispatchChannel(d, checked_channels ? limit : r.order)) {
          consumed = true;
          break;
        }
      }
      if (entry->handler(d)) {
        consumed = true;
        break;
      }
    }
    if (!consumed && !checked_channels) {
      DispatchChannel(d, limit);
    }
    // Once a probe round ends, avoid scanning its expired slots forever.
    // An outer dispatch may still be traversing the same snapshot.
    if (expired && snapshot == packet_handlers_ && snapshot.use_count() == 2) {
      std::erase_if(*snapshot, [](const auto& r) { return r.entry.expired(); });
    }
  }
}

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
  const auto& first = it->second.front().handler_slot;
  if (first.order >= limit) {
    return false;
  }
  // The callback can remove its own list node or rehash either index.
  auto entry = first.entry.lock();
  return entry && entry->handler(d);
}

void SharedUdpSocket::DispatchError(base::Status err) {
  LOGE("SharedUdpSocket receive failed: port={}, error={}", local_.port(),
       err.ToString());
  // Errors are rare. Merge weak snapshots here instead of scanning every
  // channel on each successful receive. Callbacks can close other channels.
  auto snapshot = *packet_handlers_;
  snapshot.reserve(snapshot.size() + channel_entries_.size());
  for (const auto& [id, it] : channel_entries_) {
    snapshot.push_back(it->handler_slot);
  }
  std::sort(snapshot.begin(), snapshot.end(), [](const auto& a, const auto& b) {
    return a.priority != b.priority ? a.priority > b.priority
                                    : a.order < b.order;
  });
  for (const auto& r : snapshot) {
    if (auto entry = r.entry.lock(); entry && entry->error_handler) {
      entry->error_handler(err);
    }
  }
}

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
        std::memcpy(&word, ip.data() + i, sizeof(word));
        mix(word);
      }
    }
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
