#include "p2p/stun/stun_server.h"

#include <unordered_map>

#include "base/clock.h"
#include "base/logging.h"
#include "p2p/stun/codec_internal.h"

namespace p2p {
namespace {

bool Concrete(Address a) {
  auto ip = a.host();
  if (!ip.IsInitialized() || !a.port() || ip == base::IpAddress::Any4() ||
      ip == base::IpAddress::Any6()) {
    return false;
  }
  return ip.IsIPv4() ? ip.data()[0] < 224 : ip.data()[0] != 0xff;
}

bool Rectangle(const std::vector<Address>& a) {
  return a.size() == 1 ||
         (a[0].host() != a[3].host() && a[0].port() != a[3].port() &&
          a[0].host().family() == a[3].host().family() &&
          a[1] == Address(a[0].host(), a[3].port()) &&
          a[2] == Address(a[3].host(), a[0].port()));
}

// Subscriptions own this state. Sockets hold only weak handler references.
// Only response bytes and counters need to survive a pending send after Stop.
struct ServerRun {
  std::vector<StunServerSocketConfig> configs;
  StunServerOptions options;
  std::shared_ptr<StunServerStats> stats;
  base::Timestamp window = base::Clock::Get()->Now();
  uint32_t total = 0;
  std::unordered_map<std::string, uint32_t> counts;

  bool Allow(const base::IpAddress& ip) {
    if (!options.max_requests_per_second && !options.max_requests_per_ip) {
      return true;
    }
    auto now = base::Clock::Get()->Now();
    if (now - window >= base::TimeDelta::FromSeconds(1)) {
      window = now;
      total = 0;
      counts.clear();
    }
    if (options.max_requests_per_second &&
        total >= options.max_requests_per_second) {
      return false;
    }
    if (options.max_requests_per_ip) {
      constexpr size_t kMaxSources = 4096;
      auto key = ip.ToString();
      if (counts.size() >= kMaxSources && !counts.contains(key)) {
        return false;
      }
      auto& count = counts[key];
      if (count >= options.max_requests_per_ip) {
        return false;
      }
      ++count;
    }
    ++total;
    return true;
  }

  bool SendResponse(size_t index, Address to, const Message& response) {
    auto bytes = std::make_shared<std::vector<std::byte>>(Encode(response));
    if (bytes->empty() || bytes->size() > options.max_response_bytes) {
      ++stats->oversized_packets;
      return false;
    }
    base::ConstBuffer buffer = *bytes;
    base::Datagram packet{{&buffer, 1}, to};
    auto status = configs[index].socket->SendBatch(
        {&packet, 1},
        [bytes, counters = stats,
         error = response.error.has_value()](base::SendBatchResult r) {
          if (r.status.ok()) {
            ++counters->sent_responses;
            if (error) {
              ++counters->error_responses;
            }
          } else {
            ++counters->send_failures;
            BASE_LOG_EVERY_N_SEC(Error, 5, "STUN send failed: {}",
                                 r.status.ToString());
          }
        });
    if (!status.ok()) {
      ++stats->send_failures;
      BASE_LOG_EVERY_N_SEC(Error, 5, "STUN submission failed: {}",
                           status.ToString());
    }
    return status.ok();
  }

  bool Handle(size_t i, const base::ReceivedDatagram& d) {
    // Never charge unrelated shared-socket traffic against the STUN quota.
    auto b = d.payload;
    if (b.size() < 20 || b[0] != std::byte{0} || b[1] != std::byte{1} ||
        b[4] != std::byte{0x21} || b[5] != std::byte{0x12} ||
        b[6] != std::byte{0xa4} || b[7] != std::byte{0x42}) {
      return false;
    }
    ++stats->received_requests;
    if (b.size() > options.max_request_bytes) {
      ++stats->oversized_packets;
      return true;
    }
    if (!Concrete(d.peer)) {
      ++stats->malformed_packets;
      return true;
    }
    if (!Allow(d.peer.host())) {
      ++stats->rate_limited;
      return true;
    }
    std::optional<BindingError> issue;
    auto m = detail::DecodeRequest(b, issue);
    if (!m) {
      ++stats->malformed_packets;
      return true;
    }
    if (m->has_change && configs.size() == 1 &&
        (!issue || issue->code == ErrorCode::UnknownAttribute)) {
      if (!issue) {
        issue =
            BindingError{ErrorCode::UnknownAttribute, "Unknown Attribute", {}};
      }
      issue->unknown_attributes.push_back(0x0003);
    }
    Message reply;
    reply.id = m->id;
    reply.software = options.software;
    reply.fingerprint = options.enable_fingerprint || m->fingerprint;
    if (issue) {
      if (issue->code == ErrorCode::UnknownAttribute) {
        ++stats->unsupported_requests;
      } else {
        ++stats->malformed_packets;
      }
      reply.type = MessageType::BindingError;
      reply.error = std::move(issue);
      SendResponse(i, d.peer, reply);
      return true;
    }
    switch (m->change) {
      case ChangeRequest::None:
        ++stats->binding_requests;
        break;
      case ChangeRequest::Port:
        ++stats->change_port_requests;
        break;
      case ChangeRequest::Ip:
        ++stats->change_ip_requests;
        break;
      case ChangeRequest::IpAndPort:
        ++stats->change_both_requests;
        break;
    }
    // XOR selects the source relative to the request destination. OTHER
    // always names the opposite corner, regardless of the selected source.
    auto out = i ^ (static_cast<unsigned>(m->change) >> 1);
    reply.type = MessageType::BindingSuccess;
    reply.include_mapped = true;
    reply.origin = configs[out].advertised;
    reply.mapped = d.peer;
    if (configs.size() == 4) {
      reply.other = configs[i ^ 3].advertised;
    }
    if (!SendResponse(out, d.peer, reply) && out != i) {
      // The alternate socket could not submit the response. Report this
      // from the original socket instead of suggesting a filtering timeout.
      Message failure;
      failure.id = m->id;
      failure.type = MessageType::BindingError;
      failure.error = BindingError{ErrorCode::ServerError, "Server Error", {}};
      failure.fingerprint = reply.fingerprint;
      SendResponse(i, d.peer, failure);
    }
    return true;
  }
};
}  // namespace

base::Status StunServer::Start(std::vector<SharedUdpSocket::Ptr> sockets) {
  std::vector<StunServerSocketConfig> configs;
  for (auto& socket : sockets) {
    configs.push_back({std::move(socket), {}});
  }
  return Start(std::move(configs), {});
}

base::Status StunServer::Start(std::vector<StunServerSocketConfig> configs,
                               StunServerOptions options) {
  if (!subscriptions_.empty()) {
    return base::FailedPreconditionError("STUN server already running");
  }
  if (configs.size() != 1 && configs.size() != 4) {
    return base::InvalidArgumentError("expected one or four sockets");
  }
  if (options.software.size() > 127 || options.max_request_bytes < 20 ||
      options.max_request_bytes > 65507 || options.max_response_bytes < 20 ||
      options.max_response_bytes > 65507) {
    return base::InvalidArgumentError("invalid STUN software or packet limit");
  }
  std::vector<Address> local, advertised;
  for (auto& config : configs) {
    auto& socket = config.socket;
    if (!socket || !Concrete(socket->local()) ||
        &socket->executor() != &configs.front().socket->executor()) {
      return base::InvalidArgumentError(
          "bind concrete addresses on one executor");
    }
    local.push_back(socket->local());
    config.advertised = config.advertised.value_or(socket->local());
    auto external = *config.advertised;
    if (!Concrete(external) ||
        external.host().family() != socket->local().host().family()) {
      return base::InvalidArgumentError("invalid advertised address");
    }
    advertised.push_back(external);
  }
  if (!Rectangle(local) || !Rectangle(advertised)) {
    return base::InvalidArgumentError("invalid RFC 5780 address layout");
  }
  auto run = std::make_shared<ServerRun>();
  run->options = std::move(options);
  run->configs = std::move(configs);
  stats_ = run->stats = std::make_shared<StunServerStats>();
  for (size_t i = 0; i < run->configs.size(); ++i) {
    subscriptions_.push_back(run->configs[i].socket->RegisterPacketHandler(
        100, [run, i](const auto& d) { return run->Handle(i, d); }));
  }
  return {};
}

void StunServer::Stop() {
  subscriptions_.clear();
}

StunServerStats StunServer::stats() const {
  return stats_ ? *stats_ : StunServerStats{};
}
}  // namespace p2p
