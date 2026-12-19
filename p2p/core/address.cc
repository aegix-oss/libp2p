#include "p2p/core/address.h"
namespace p2p {
bool ValidAddress(base::SocketAddress a) {
  auto ip = a.host();
  if (!ip.IsInitialized() || !a.port() || ip == base::IpAddress::Any6()) {
    return false;
  }
  if (ip.IsIPv4()) {
    return ip.data()[0] != 0 && ip.data()[0] < 224;
  }
  return ip.data()[0] != 255;
}

}  // namespace p2p
