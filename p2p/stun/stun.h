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

// Fields supported by the Binding request and success response codec.
struct Message {
  // Reused on retransmission and echoed by the server to match responses.
  Id id{};
  // False for a Binding request, true for a successful response.
  bool response = false;
  // CHANGE-REQUEST mask: 0 keeps the source, 2 changes port, 4 changes IP, and
  // 6 changes both.
  unsigned change = 0;
  // Client endpoint seen by the server. XOR-MAPPED-ADDRESS takes precedence
  // over MAPPED-ADDRESS.
  std::optional<Address> mapped;
  // RESPONSE-ORIGIN identifies the endpoint that sent the response.
  std::optional<Address> origin;
  // OTHER-ADDRESS advertises a server endpoint with a different IP and port
  // for behavior discovery.
  std::optional<Address> other;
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
};

// Send to target and accept only matching replies from expected. For an
// ordinary request expected equals target. Set it to the requested alternate
// source for a change request. initial_ms must be 1 to 10000 ms. The three
// attempts wait 1, 2 and 4 times that interval after each send completes.
base::coro::Task<Reply> Bind(SharedUdpSocket::Ptr,
                             Address target,
                             unsigned change,
                             Address expected,
                             int initial_ms = 300);

// Serve Binding requests through shared UDP subscriptions. Destroy on the
// socket owner thread to unregister the subscriptions.
class StunServer {
 public:
  // Start once with a single concrete endpoint for ordinary Binding, or four
  // endpoints ordered A:p, A:q, B:p, B:q for behavior discovery. A and B must
  // be distinct IPs of one family and p and q must differ.
  base::Status Start(std::vector<SharedUdpSocket::Ptr>);

 private:
  // Keep each response source alive while the service runs.
  std::vector<SharedUdpSocket::Ptr> sockets_;
  // One subscription per endpoint. Released before the socket references.
  std::vector<SharedUdpSocket::Subscription> subscriptions_;
};

}  // namespace p2p
