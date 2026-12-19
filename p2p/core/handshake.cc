#include "p2p/core/handshake.h"

#include "base/random.h"

namespace p2p {

// Wire format

HandshakeBytes EncodeHandshakePacket(const HandshakePacket& p) {
  HandshakeBytes b{};
  std::copy(kHandshakeMagic.begin(), kHandshakeMagic.end(), b.begin());
  b[4] = std::byte{1};
  b[5] = std::byte(p.type);
  // Zero initialization clears reserved flags and the high byte of length.
  b[9] = std::byte(b.size());
  std::copy_n(p.transaction.bytes.begin(), 16, b.begin() + 10);
  std::copy_n(p.token.bytes.begin(), 16, b.begin() + 26);
  for (int i = 0; i < 8; ++i) {
    b[42 + i] = std::byte((p.pair_id >> (56 - 8 * i)) & 255);
  }
  std::copy_n(p.value.bytes.begin(), 16, b.begin() + 50);
  return b;
}

std::optional<HandshakePacket> DecodeHandshakePacket(base::ConstBuffer b) {
  // Check the exact size before touching any fixed offset in borrowed input.
  if (!IsHandshakePacket(b) || b[4] != std::byte{1} || b[5] < std::byte{1} ||
      b[5] > std::byte{4} || b[6] != std::byte{} || b[7] != std::byte{} ||
      b[8] != std::byte{} || b[9] != std::byte(b.size())) {
    return {};
  }
  HandshakePacket p{};
  p.type = static_cast<HandshakePacketType>(b[5]);
  std::copy_n(b.begin() + 10, 16, p.transaction.bytes.begin());
  std::copy_n(b.begin() + 26, 16, p.token.bytes.begin());
  for (int i = 0; i < 8; ++i) {
    p.pair_id = (p.pair_id << 8) | std::to_integer<unsigned>(b[42 + i]);
  }
  std::copy_n(b.begin() + 50, 16, p.value.bytes.begin());
  if (!p.pair_id || p.transaction.empty() || p.token.empty() ||
      p.value.empty()) {
    return {};
  }
  return p;
}

bool IsHandshakePacket(base::ConstBuffer b) {
  return b.size() == HandshakeBytes{}.size() &&
         std::equal(kHandshakeMagic.begin(), kHandshakeMagic.end(), b.begin());
}

// Per-candidate connectivity checks

base::Status ConnectivityCheck::Start(base::SocketAddress expected) {
  // A failed restart must not leave the previous path verified.
  *this = ConnectivityCheck{};
  if (!ValidAddress(expected)) {
    return base::InvalidArgumentError("invalid path");
  }
  auto status = base::FillSecureRandom(challenge_.bytes);
  if (!status.ok()) {
    return status;
  }
  peer_ = expected;
  return status;
}

bool ConnectivityCheck::OnProbe(base::SocketAddress from, Challenge value) {
  if (!ValidAddress(from) || from.host() != peer_.host() || value.empty() ||
      value == challenge_) {
    return false;
  }
  // An authenticated session may reveal a different source port. Never
  // transfer evidence from the advertised port to the observed one.
  if (received_) {
    return from == peer_ && value == *received_;
  }
  if (from != peer_) {
    acknowledged_ = false;
  }
  peer_ = from;
  received_ = value;
  return true;
}

void ConnectivityCheck::OnAck(base::SocketAddress from, Challenge echo) {
  if (from == peer_ && echo == challenge_ && !echo.empty()) {
    acknowledged_ = true;
  }
}

}  // namespace p2p
