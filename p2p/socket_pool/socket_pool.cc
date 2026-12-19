#include "p2p/socket_pool/socket_pool.h"
#include <algorithm>

#include "base/logging.h"

namespace p2p {

SocketPool::SocketPool(TransactionId transaction, size_t capacity)
    : transaction_(transaction), capacity_(capacity) {
  LOGI("SocketPool constructed: tx={}", transaction_.ToString());
}

SocketPool::~SocketPool() {
  LOGI("SocketPool destroyed: remaining_sockets={}", sockets_.size());
}

base::StatusOr<SocketId> SocketPool::Open(
    base::Executor& e,
    base::IpAddress ip,
    base::SocketOptions options,
    std::shared_ptr<PendingBudget> budget) {
  if (transaction_.empty() || sockets_.size() >= capacity_) {
    return base::FailedPreconditionError("pool closed or full");
  }
  options.address_family = ip.family();
  auto io = SharedUdpSocket::Open(e, {ip, 0}, options, std::move(budget));
  if (!io.ok()) {
    BASE_LOG_EVERY_N_SEC(Warning, 5, "Candidate bind failed: tx={} error={}",
                         transaction_.ToString(), io.status().ToString());
    return io.status();
  }
  sockets_.push_back({std::move(*io), false});
  LOGI("Candidate socket opened: tx={} socket={} family={}",
       transaction_.ToString(), sockets_.size(), ip.IsIPv4() ? "IPv4" : "IPv6");
  return SocketId{sockets_.size()};
}

SocketId SocketPool::Attach(SharedUdpSocket::Ptr io) {
  if (!io || transaction_.empty() || sockets_.size() >= capacity_ ||
      std::any_of(sockets_.begin(), sockets_.end(),
                  [&](const Entry& entry) { return entry.io == io; })) {
    return {};
  }
  sockets_.push_back({std::move(io), true});
  return SocketId{sockets_.size()};
}

SharedUdpSocket::Ptr SocketPool::Find(SocketId id) const {
  if (!id || id.value > sockets_.size()) {
    return {};
  }
  return sockets_[id.value - 1].io;
}

base::coro::Task<base::Status> SocketPool::async_send(TransactionId id,
                                                      SocketId socket,
                                                      base::SocketAddress to,
                                                      base::ConstBuffer bytes) {
  auto io = Find(socket);
  if (!io || id != transaction_ ||
      to.host().family() != io->local().host().family()) {
    co_return base::InvalidArgumentError("unregistered candidate");
  }
  // Keep the descriptor and socket in this frame while the sender owns bytes.
  base::Datagram packet{{&bytes, 1}, to};
  auto result = co_await io->async_send(packet);
  if (!result.status.ok()) {
    BASE_LOG_EVERY_N_SEC(Warning, 5,
                         "Punch send failed: tx={} socket={} error={}",
                         id.ToString(), socket.value, result.status.ToString());
  }
  co_return result.status;
}

base::coro::Task<void> SocketPool::async_stop(SocketId published) {
  LOGI("SocketPool stopping: tx={} sockets={} published_socket={}",
       transaction_.ToString(), sockets_.size(), published.value);
  std::vector<std::shared_ptr<base::coro::Event>> events;
  for (size_t i = 0; i < sockets_.size(); ++i) {
    const auto& entry = sockets_[i];
    if (i + 1 != published.value &&
        (!entry.borrowed || entry.io.use_count() == 1)) {
      events.push_back(entry.io->closed_event());
    }
  }
  sockets_.clear();
  transaction_ = {};
  for (auto& event : events) {
    co_await *event;
  }
  LOGI("SocketPool drained: closed_sockets={}", events.size());
}

}  // namespace p2p
