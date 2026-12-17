#pragma once
#include "p2p/core/shared_udp_socket.h"

namespace p2p {

// Resolved IP and port. Resolve host names before calling Bind.
using Address = base::SocketAddress;

// 96-bit STUN transaction ID, distinct from the 128-bit P2P TransactionId.
using Id = std::array<std::byte, 12>;

// One configured STUN server before DNS resolution.
struct StunInfo {
  // Host name or numeric IP without a scheme or port suffix.
  std::string host;
  // Nonzero UDP service port. Defaults to the standard STUN port.
  uint16_t port = 3478;
};

enum class MessageType : uint16_t {
  BindingRequest = 0x0001,
  BindingSuccess = 0x0101,
  BindingError = 0x0111,
};

// CHANGE-REQUEST selects which parts of the response source should change.
enum class ChangeRequest : uint32_t {
  None = 0x00,
  Port = 0x02,
  Ip = 0x04,
  IpAndPort = 0x06,
};

enum class ErrorCode : uint16_t {
  BadRequest = 400,
  UnknownAttribute = 420,
  ServerError = 500,
};

struct BindingError {
  ErrorCode code;
  std::string reason;
  std::vector<uint16_t> unknown_attributes;
};

// Only success responses carry addresses. Errors keep their own details.
struct Message {
  // Reused on retransmission and echoed by the server to match responses.
  Id id{};
  MessageType type = MessageType::BindingRequest;
  std::optional<BindingError> error;
  ChangeRequest change = ChangeRequest::None;
  // A zero-valued CHANGE-REQUEST still counts as present on the wire.
  bool has_change = false;
  // Also emit the legacy MAPPED-ADDRESS in behavior discovery responses.
  bool include_mapped = false;
  // Client endpoint seen by the server. XOR-MAPPED-ADDRESS takes precedence
  // over MAPPED-ADDRESS.
  std::optional<Address> mapped;
  // RESPONSE-ORIGIN identifies the endpoint that sent the response.
  std::optional<Address> origin;
  // OTHER-ADDRESS advertises a server endpoint with a different IP and port
  // for behavior discovery.
  std::optional<Address> other;
  std::string software;
  // Emit a final CRC-32 fingerprint. Decode verifies it whenever present.
  bool fingerprint = false;
};

// Serialize one message in network byte order into an owned buffer.
std::vector<std::byte> Encode(const Message&);

// Parse a complete datagram into owned values. Malformed or unsupported
// messages yield no value. Bind checks the actual source and transaction ID.
std::optional<Message> Decode(base::ConstBuffer);

// Outcome of a Binding transaction, including all retries.
struct Reply {
  // Validated success response. Empty on failure.
  std::optional<Message> message;
  // Actual local destination of the response. Valid only on success.
  Address local;
  // True when all attempts expired. An empty message without a timeout
  // indicates another failure, such as invalid input or an IO error.
  bool timeout = false;
  // A matched error terminates retries without supplying a usable mapping.
  std::optional<BindingError> error;
};

// Accept success only from expected and errors from expected or target. For an
// ordinary request expected equals target. Set it to the requested alternate
// source for a change request. initial_ms must be 1 to 10000 ms. The three
// attempts wait 1, 2 and 4 times that interval after each send completes.
base::coro::Task<Reply> Bind(SharedUdpSocket::Ptr,
                             Address target,
                             ChangeRequest change,
                             Address expected,
                             int initial_ms = 300);

}  // namespace p2p
