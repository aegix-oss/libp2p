#pragma once

// Legacy names for the UDP handshake shared by Direct and Punch.
// New callers should include p2p/core/handshake.h and use HandshakePacket
// and ConnectivityCheck directly. All wire and validation logic lives there.
#include "p2p/core/handshake.h"

namespace p2p {

// Probe and Ack check reachability. Confirm and ConfirmAck finalize selection.
using PacketType = HandshakePacketType;

// Decoded fields and their fixed-size wire representation.
using PunchPacket = HandshakePacket;
using PunchBytes = HandshakeBytes;

// Four-byte prefix used to recognize handshake traffic on a shared socket.
inline constexpr auto kPunchMagic = kHandshakeMagic;

// Serialize caller-supplied fields without checking their validity.
inline PunchBytes EncodePunch(const PunchPacket& p) {
  return EncodeHandshakePacket(p);
}

// Return an empty optional for malformed packets. The caller still checks
// the decoded transaction, session token and pair ID against the active task.
inline auto DecodePunch(base::ConstBuffer b) {
  return DecodeHandshakePacket(b);
}

// Quick filter for size and magic only. Call DecodePunch before dispatch.
inline bool IsPunchPacket(base::ConstBuffer b) {
  return IsHandshakePacket(b);
}

// Compare only the packet size and transaction bytes to route a datagram
// among tasks sharing a listener. A match alone never authorizes a reply.
inline bool MatchesPunchTransaction(base::ConstBuffer b,
                                    const TransactionId& t) {
  return MatchesHandshakeTransaction(b, t);
}

// Use one validator per candidate pair. Call Start(expected) successfully
// before recording packets. verified() requires both a peer probe and a
// matching echo at the same endpoint. The task handles final confirmation.
class PunchValidator : public ConnectivityCheck {
 public:
  // Returns true for the first accepted probe and its exact retransmissions.
  // Authorize any source port change before calling. Accepting a new port
  // clears any acknowledgment previously recorded for the advertised port.
  bool ObserveProbe(Address a, Challenge c) { return OnProbe(a, c); }

  // Record an acknowledgment only when the current peer echoes challenge().
  void ObserveAck(Address a, Challenge c) { OnAck(a, c); }
};

}  // namespace p2p
