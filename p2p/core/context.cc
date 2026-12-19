#include "p2p/core/context.h"

#include "p2p/socket_pool/socket_pool.h"

namespace p2p {
base::StatusOr<SocketId> Context::OpenSocket(base::IpAddress ip) {
  auto id = pool.Open(executor, ip, options, budget);
  if (id.ok()) {
    subscribe(*id);
  }
  return id;
}

SocketId Context::AttachSocket(SharedUdpSocket::Ptr socket) {
  auto id = pool.Attach(std::move(socket));
  if (id) {
    subscribe(id);
  }
  return id;
}
}  // namespace p2p
