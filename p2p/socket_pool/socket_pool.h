#pragma once
#include "p2p/core/shared_udp_socket.h"

namespace p2p {
// A pool belongs to one traversal. Socket IDs are scoped to its transaction.
// Direct sockets are owned here. A server listener can be borrowed
// independently.
class SocketPool {
 public:
  explicit SocketPool(TransactionId transaction, size_t capacity = 2);
  ~SocketPool();
  base::StatusOr<SocketId> Open(base::Executor&,
                                base::IpAddress,
                                base::SocketOptions,
                                std::shared_ptr<PendingBudget>);
  SocketId Attach(SharedUdpSocket::Ptr);
  SharedUdpSocket::Ptr Find(SocketId) const;
  // Borrow immutable bytes through completion. The awaiting caller keeps
  // the pool and payload alive, including while cancellation drains.
  base::coro::Task<base::Status> async_send(TransactionId,
                                            SocketId,
                                            base::SocketAddress,
                                            base::ConstBuffer);
  // Release all references before waiting. The published channel owns
  // its socket independently and must never block transaction shutdown.
  base::coro::Task<void> async_stop(SocketId published = {});

 private:
  TransactionId transaction_;
  size_t capacity_;
  struct Entry {
    SharedUdpSocket::Ptr io;
    bool borrowed;
  };
  std::vector<Entry> sockets_;
};

}  // namespace p2p
