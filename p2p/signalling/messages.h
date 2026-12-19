#pragma once

#include <cstdint>
#include <optional>
#include <variant>
#include <vector>

#include "p2p/core/candidate.h"
#include "p2p/core/error.h"
#include "p2p/core/ids.h"
#include "p2p/punch/punch_types.h"

namespace p2p {

// Negotiation establishes roles before any method-specific request.
enum class Operation {
  NegotiateTraversal,
  SelectPunchListener,
  SendPunchPacketCone,
  SendPunchPacketEasySym,
  SendPunchPacketHardSym,
  SendPunchPacketBothEasySym
};

enum class MessageKind { Request, Response };

// Only direct addresses are exchanged up front. Mapped addresses depend on
// the listening socket selected after admission.
struct NegotiateTraversal {
  std::vector<Candidate> candidates;
  PunchCapabilities capabilities;
  bool operator==(const NegotiateTraversal&) const = default;
};

struct TraversalNegotiated {
  std::vector<Candidate> listeners;
  PunchCapabilities capabilities;
  PunchDecision decision;
  bool operator==(const TraversalNegotiated&) const = default;
};

struct SelectPunchListener {
  uint64_t pair_id{};
  bool force_new = false;
  bool prefer_port_mapping = true;
  bool operator==(const SelectPunchListener&) const = default;
};

struct ListenerSelected {
  Candidate listener;
  bool operator==(const ListenerSelected&) const = default;
};

// The target must match an authorized candidate. Retries never reset the probe
// budget.
struct SendPunchPacketCone {
  uint64_t pair_id{};
  Address dest_addr;
  uint16_t packets_per_batch = 1;
  uint16_t batches = 8;
  uint16_t interval_ms = 100;
  bool operator==(const SendPunchPacketCone&) const = default;
};

// Version 1 authorizes one endpoint per predictable symmetric attempt.
struct SendPunchPacketEasySym {
  Address listener_mapped_addr;
  std::vector<base::IpAddress> public_ips;
  uint16_t base_port_num{};
  uint16_t max_port_num{};
  bool is_incremental{};
  bool operator==(const SendPunchPacketEasySym&) const = default;
};

struct SendPunchPacketHardSym {
  Address listener_mapped_addr;
  std::vector<base::IpAddress> public_ips;
  uint32_t port_index{};
  uint32_t round{};
};

struct SendPunchPacketBothEasySym {
  uint32_t udp_socket_count{};
  base::IpAddress public_ip;
  uint16_t dst_port_num{};
  uint32_t wait_time_ms{};
  bool operator==(const SendPunchPacketBothEasySym&) const = default;
};

struct HardSymResult {
  uint32_t next_port_index{};
};

struct BothEasySymResult {
  bool is_busy{};
  std::optional<Address> base_mapped_addr;
};

// Returned after the requested batch ends, independently of path success.
struct PunchCompleted {};

struct TraversalError {
  FailureReason reason;
};

using TraversalPayload = std::variant<NegotiateTraversal,
                                      TraversalNegotiated,
                                      SelectPunchListener,
                                      ListenerSelected,
                                      SendPunchPacketCone,
                                      PunchCompleted,
                                      SendPunchPacketEasySym,
                                      SendPunchPacketHardSym,
                                      SendPunchPacketBothEasySym,
                                      HardSymResult,
                                      BothEasySymResult,
                                      TraversalError>;

// The application authenticates the transport peer. Responses swap peer
// IDs and echo correlation fields. Request IDs are independent of pair IDs.
// A session token correlates UDP and signaling traffic.
// It does not authenticate a peer.
struct TraversalMessage {
  TransactionId transaction_id;
  uint64_t request_id{};
  SessionToken session_token;
  Operation type{};
  MessageKind kind{};
  PeerId local_peer;
  PeerId remote_peer;
  TraversalPayload payload;
};

}  // namespace p2p
