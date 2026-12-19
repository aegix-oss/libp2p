#pragma once
#include <span>
#include "p2p/signalling/messages.h"

namespace p2p {
// One bounded, versioned frame per message. Authentication is external.
using SignalFrame = std::vector<std::byte>;
std::optional<SignalFrame> EncodeSignal(const TraversalMessage&);
std::optional<TraversalMessage> DecodeSignal(std::span<const std::byte>);
}  // namespace p2p
