#pragma once
#include "base/network/socket_address.h"

namespace p2p {

// Resolved IP and port shared by STUN, NAT detection and traversal.
using Address = base::SocketAddress;

bool ValidAddress(Address);

}  // namespace p2p
