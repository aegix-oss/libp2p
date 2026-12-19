#ifndef P2P_CORE_IDS_H_
#define P2P_CORE_IDS_H_
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include "base/statusor.h"

namespace p2p {

// Fixed-width identifier. Tag prevents mixing unrelated IDs even when their
// byte lengths match.
template <class Tag, size_t Size>
struct ByteId {
  // Identifier bytes in display order. Default construction clears all bytes.
  std::array<std::byte, Size> bytes{};

  // Return true if every byte is zero.
  bool empty() const {
    return std::all_of(bytes.begin(), bytes.end(),
                       [](auto b) { return b == std::byte{}; });
  }

  // Encode each byte as two lowercase hex digits with no prefix or separators.
  std::string ToString() const {
    constexpr char hex[] = "0123456789abcdef";
    std::string text(Size * 2, '0');
    for (size_t i = 0; i < Size; ++i) {
      const auto b = std::to_integer<unsigned>(bytes[i]);
      text[2 * i] = hex[b >> 4];
      text[2 * i + 1] = hex[b & 15];
    }
    return text;
  }

  // Accept exactly twice Size hex digits in either case. Reject malformed
  // input without changing the caller's data.
  static base::StatusOr<ByteId> Parse(std::string_view text) {
    if (text.size() != Size * 2) {
      return base::InvalidArgumentError("Invalid ID length");
    }
    auto nibble = [](char c) -> int {
      if (c >= '0' && c <= '9') {
        return c - '0';
      }
      if (c >= 'a' && c <= 'f') {
        return c - 'a' + 10;
      }
      if (c >= 'A' && c <= 'F') {
        return c - 'A' + 10;
      }
      return -1;
    };
    ByteId id;
    for (size_t i = 0; i < Size; ++i) {
      const int hi = nibble(text[2 * i]), lo = nibble(text[2 * i + 1]);
      if (hi < 0 || lo < 0) {
        return base::InvalidArgumentError("Invalid ID hex digit");
      }
      id.bytes[i] = static_cast<std::byte>((hi << 4) | lo);
    }
    return id;
  }

  // Compare all bytes of IDs with the same tag and size.
  friend bool operator==(const ByteId&, const ByteId&) = default;
};

// Type tags distinguish peer identity from traversal transaction identity.
struct PeerTag;
struct TransactionTag;
// 32-byte peer identifier. The application verifies the peer identity.
using PeerId = ByteId<PeerTag, 32>;
// 16-byte traversal transaction ID. STUN uses a separate 12-byte Id.
using TransactionId = ByteId<TransactionTag, 16>;
// Correlates UDP and signalling traffic without authenticating the peer.
using Challenge = ByteId<struct ChallengeTag, 16>;
using SessionToken = ByteId<struct SessionTag, 16>;

// Process-local handle with a distinct type for each resource category.
template <class Tag>
struct LocalId {
  // Zero denotes an unassigned handle.
  uint64_t value = 0;

  // Test whether an ID is assigned, without checking resource liveness.
  explicit operator bool() const { return value != 0; }

  // Compare numeric values within the same resource category.
  friend bool operator==(const LocalId&, const LocalId&) = default;
};

// Separate socket, channel and network identifiers at compile time.
struct SocketTag;
struct ChannelTag;
struct NetworkTag;
// Logical socket identifier independent of the native OS descriptor.
using SocketId = LocalId<SocketTag>;
// Channel routing key unique within one IO service while in use.
using ChannelId = LocalId<ChannelTag>;
// Generation from one NetworkMonitor instance. Zero disables NAT cache reuse.
using NetworkId = LocalId<NetworkTag>;

// Fill a fresh traversal ID with secure random bytes or return the random
// source error.
base::StatusOr<TransactionId> GenerateTransactionId();

}  // namespace p2p
#endif
