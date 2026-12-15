#pragma once
#include <functional>
#include <memory>

#include "base/network/udp_packet.h"
#include "p2p/core/ids.h"
namespace p2p {

// Select a channel synchronously from a borrowed datagram. A zero ID or an ID
// outside this endpoint group drops the packet. Do not block or retain the
// payload.
using DatagramClassifier =
    std::function<ChannelId(const base::ReceivedDatagram&)>;

// Per-channel routing policy. Configure transport features on the shared
// socket.
struct ChannelOptions {
  // Unique within the IO service. Zero requests automatic assignment unless a
  // classifier is supplied, in which case a nonzero ID is required.
  ChannelId id{};
  // Without a classifier only one channel may own the endpoint pair. All
  // channels sharing a pair must reference the same classifier object.
  std::shared_ptr<const DatagramClassifier> classifier;
};

}  // namespace p2p
