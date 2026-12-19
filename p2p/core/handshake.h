#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>

#include "base/network/udp_socket.h"
#include "p2p/core/address.h"
#include "p2p/core/ids.h"

namespace p2p {

// UDP handshake packets are shared by direct and punched connections.
enum class HandshakePacketType : uint8_t {
  Probe = 1,
  Ack,
  Confirm,
  ConfirmAck
};

// The wire header occupies 10 bytes. IDs and challenges are opaque byte
// strings. Only the packet length and pair ID use network byte order.
inline constexpr std::array<std::byte, 4> kHandshakeMagic{
    std::byte{'P'}, std::byte{'2'}, std::byte{'P'}, std::byte{'3'}};

struct HandshakePacket {
  HandshakePacketType type;
  TransactionId transaction;
  SessionToken token;
  uint64_t pair_id;
  Challenge value;
};

using HandshakeBytes = std::array<std::byte, 66>;

HandshakeBytes EncodeHandshakePacket(const HandshakePacket&);

std::optional<HandshakePacket> DecodeHandshakePacket(base::ConstBuffer);

bool IsHandshakePacket(base::ConstBuffer);

// Fast routing check on borrowed bytes. A match still requires full decoding
// and token validation before any state transition or reply.
inline bool MatchesHandshakeTransaction(base::ConstBuffer bytes,
                                        const TransactionId& transaction) {
  constexpr size_t kTransactionOffset = 10;
  return bytes.size() == std::tuple_size_v<HandshakeBytes> &&
         std::equal(transaction.bytes.begin(), transaction.bytes.end(),
                    bytes.begin() + kTransactionOffset);
}

// Per-candidate connectivity checks

// One instance per candidate socket and path. The caller checks the socket,
// transaction, token, path and deadline before dispatch.
// Track the peer's probe and the echo of our challenge independently.
// The owning transaction handles UDP I/O and final confirmation.
class ConnectivityCheck {
 public:
  base::Status Start(base::SocketAddress expected);
  bool OnProbe(base::SocketAddress source, Challenge value);
  void OnAck(base::SocketAddress source, Challenge echo);
  bool verified() const { return received_ && acknowledged_; }
  const Challenge& challenge() const { return challenge_; }
  base::SocketAddress peer() const { return peer_; }

 private:
  base::SocketAddress peer_;
  Challenge challenge_;
  std::optional<Challenge> received_;
  bool acknowledged_ = false;
};

}  // namespace p2p
