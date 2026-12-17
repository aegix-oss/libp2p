#pragma once

#include "p2p/stun/stun.h"

namespace p2p {

struct StunServerSocketConfig {
  SharedUdpSocket::Ptr socket;
  // Public IP and port reported to clients. Defaults to the bound address.
  std::optional<Address> advertised;
};

struct StunServerOptions {
  std::string software;
  bool enable_fingerprint = false;
  // Fixed one-second windows shared by all sockets. Zero disables a limit.
  uint32_t max_requests_per_second = 0;
  uint32_t max_requests_per_ip = 0;
  size_t max_request_bytes = 1200;
  size_t max_response_bytes = 1200;
};

struct StunServerStats {
  uint64_t received_requests = 0;
  uint64_t sent_responses = 0;
  uint64_t binding_requests = 0;
  uint64_t change_ip_requests = 0;
  uint64_t change_port_requests = 0;
  uint64_t change_both_requests = 0;
  uint64_t malformed_packets = 0;
  uint64_t unsupported_requests = 0;
  uint64_t error_responses = 0;
  uint64_t send_failures = 0;
  uint64_t rate_limited = 0;
  uint64_t oversized_packets = 0;
};

// Serve Binding requests through shared UDP subscriptions. Destroy on the
// socket owner thread to unregister the subscriptions.
class StunServer {
 public:
  StunServer() = default;
  StunServer(const StunServer&) = delete;
  StunServer& operator=(const StunServer&) = delete;

  // Use one bound socket for ordinary Binding, or four
  // sockets ordered A:p, A:q, B:p, B:q for behavior discovery. A and B must
  // be distinct IPs of one family and p and q must differ.
  base::Status Start(std::vector<SharedUdpSocket::Ptr>);
  base::Status Start(std::vector<StunServerSocketConfig>, StunServerOptions);

  // Detach subscriptions without closing other users' sockets.
  void Stop();

  // Snapshot of the latest run, including completions after Stop.
  StunServerStats stats() const;

 private:
  std::shared_ptr<StunServerStats> stats_;
  // One subscription per socket. Released before the socket references.
  std::vector<SharedUdpSocket::Subscription> subscriptions_;
};

}  // namespace p2p
