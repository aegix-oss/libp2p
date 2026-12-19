#include "p2p/signalling/codec.h"

#include <cstring>
#include <type_traits>

namespace p2p {
namespace {
constexpr size_t kMaxFrame = 1024;

// Both directions share the v1 schema. Integers use network byte order.
// Each enum's current numeric order is frozen for this version.
template <bool Reading>
struct Codec {
  std::span<const std::byte> input;
  SignalFrame output;

  template <class T>
  bool Number(T& v) {
    static_assert(std::is_unsigned_v<T>);
    if constexpr (Reading) {
      if (input.size() < sizeof(T)) {
        return false;
      }
      v = 0;
      for (size_t i = 0; i < sizeof(T); ++i) {
        v = static_cast<T>((v << 8) | std::to_integer<unsigned>(input[i]));
      }
      input = input.subspan(sizeof(T));
    } else {
      for (size_t i = sizeof(T); i; --i) {
        output.push_back(static_cast<std::byte>((v >> ((i - 1) * 8)) & 255));
      }
    }
    return true;
  }

  template <class T>
  bool Enum(T& value, T last) {
    if (!Reading && (value < T{} || value > last)) {
      return false;
    }
    auto n = static_cast<uint8_t>(value);
    if (!Number(n) || n > static_cast<uint8_t>(last)) {
      return false;
    }
    value = static_cast<T>(n);
    return true;
  }

  bool Flag(bool& value) {
    uint8_t n = value;
    if (!Number(n) || n > 1) {
      return false;
    }
    value = n != 0;
    return true;
  }

  template <class T>
  bool Id(T& id) {
    if constexpr (Reading) {
      if (input.size() < id.bytes.size()) {
        return false;
      }
      std::memcpy(id.bytes.data(), input.data(), id.bytes.size());
      input = input.subspan(id.bytes.size());
    } else {
      output.insert(output.end(), id.bytes.begin(), id.bytes.end());
    }
    return true;
  }

  bool Ip(base::IpAddress& ip) {
    uint8_t family = 0;
    if constexpr (!Reading) {
      if (!ip.IsInitialized()) {
        return false;
      }
      family = ip.IsIPv4() ? 4 : 6;
    }
    if (!Number(family) || (family != 4 && family != 6)) {
      return false;
    }
    size_t size = family == 4 ? 4 : 16;
    if constexpr (Reading) {
      if (input.size() < size) {
        return false;
      }
      if (family == 4) {
        in_addr raw;
        std::memcpy(&raw, input.data(), 4);
        ip = base::IpAddress(raw);
      } else {
        in6_addr raw;
        std::memcpy(&raw, input.data(), 16);
        ip = base::IpAddress(raw);
      }
      input = input.subspan(size);
    } else {
      for (size_t i = 0; i < size; ++i) {
        output.push_back(std::byte(ip.data()[i]));
      }
    }
    return true;
  }

  bool Endpoint(Address& addr) {
    base::IpAddress host;
    uint16_t port = 0;
    if constexpr (!Reading) {
      host = addr.host();
      port = addr.port();
    }
    if (!Ip(host) || !Number(port) || !port) {
      return false;
    }
    addr = Address(host, port);
    return true;
  }

  bool Pair(Candidate& c) {
    return Number(c.pair_id) && c.pair_id && Endpoint(c.address) &&
           Enum(c.type, CandidateType::Predicted);
  }
  
  bool Candidates(std::vector<Candidate>& list) {
    if (list.size() > 2) {
      return false;
    }
    uint8_t n = static_cast<uint8_t>(list.size());
    if (!Number(n) || n > 2) {
      return false;
    }
    list.resize(n);
    for (auto& c : list) {
      if (!Pair(c)) {
        return false;
      }
    }
    return true;
  }

  bool Capabilities(PunchCapabilities& c) {
    return Enum(c.nat, NatType::SymmetricEasyDec) && Flag(c.cone) &&
           Flag(c.single_sym) && Flag(c.both_easy) &&
           Flag(c.try_cone_before_sym);
  }

  template <class T>
  T* Payload(TraversalMessage& m) {
    if constexpr (Reading) {
      m.payload.emplace<T>();
    }
    return std::get_if<T>(&m.payload);
  }

  bool Body(TraversalMessage& m) {
    bool response = m.kind == MessageKind::Response;
    if (response) {
      bool error = std::holds_alternative<TraversalError>(m.payload);
      if (!Flag(error)) {
        return false;
      }
      if (error) {
        auto* p = Payload<TraversalError>(m);
        return p && Enum(p->reason, FailureReason::kStopped) &&
               p->reason != FailureReason::kNone;
      }
    }
    switch (m.type) {
      case Operation::NegotiateTraversal: {
        if (response) {
          auto* p = Payload<TraversalNegotiated>(m);
          return p && Candidates(p->listeners) &&
                 Capabilities(p->capabilities) &&
                 Enum(p->decision.method, PunchMethod::EasySymToEasySym) &&
                 Id(p->decision.active_peer) && Flag(p->decision.cone_first);
        }
        auto* p = Payload<NegotiateTraversal>(m);
        return p && Candidates(p->candidates) && Capabilities(p->capabilities);
      }
      case Operation::SelectPunchListener: {
        if (response) {
          auto* p = Payload<ListenerSelected>(m);
          return p && Pair(p->listener);
        }
        auto* p = Payload<SelectPunchListener>(m);
        return p && Number(p->pair_id) && Flag(p->force_new) &&
               Flag(p->prefer_port_mapping);
      }
      case Operation::SendPunchPacketCone: {
        if (response) {
          return Payload<PunchCompleted>(m) != nullptr;
        }
        auto* p = Payload<SendPunchPacketCone>(m);
        return p && Number(p->pair_id) && Endpoint(p->dest_addr) &&
               Number(p->packets_per_batch) && Number(p->batches) &&
               Number(p->interval_ms);
      }
      case Operation::SendPunchPacketEasySym: {
        if (response) {
          return Payload<PunchCompleted>(m) != nullptr;
        }
        auto* p = Payload<SendPunchPacketEasySym>(m);
        if (!p || !Endpoint(p->listener_mapped_addr)) {
          return false;
        }
        if constexpr (Reading) {
          p->public_ips.resize(1);
        }
        return p->public_ips.size() == 1 && Ip(p->public_ips.front()) &&
               Number(p->base_port_num) && Number(p->max_port_num) &&
               Flag(p->is_incremental);
      }
      case Operation::SendPunchPacketBothEasySym: {
        if (response) {
          return Payload<PunchCompleted>(m) != nullptr;
        }
        auto* p = Payload<SendPunchPacketBothEasySym>(m);
        return p && Number(p->udp_socket_count) && Ip(p->public_ip) &&
               Number(p->dst_port_num) && Number(p->wait_time_ms);
      }
      default:
        return false;
    }
  }

  bool Message(TraversalMessage& m) {
    uint32_t magic = 0x50325001;
    return Number(magic) && magic == 0x50325001 &&
           Enum(m.type, Operation::SendPunchPacketBothEasySym) &&
           Enum(m.kind, MessageKind::Response) && Id(m.transaction_id) &&
           Number(m.request_id) && Id(m.session_token) && Id(m.local_peer) &&
           Id(m.remote_peer) && !m.local_peer.empty() &&
           !m.remote_peer.empty() && m.local_peer != m.remote_peer &&
           !m.transaction_id.empty() && m.request_id &&
           !m.session_token.empty() && Body(m);
  }
};
}  // namespace

std::optional<SignalFrame> EncodeSignal(const TraversalMessage& message) {
  Codec<false> codec{};
  auto copy = message;
  if (!codec.Message(copy) || codec.output.size() > kMaxFrame) {
    return {};
  }
  return std::move(codec.output);
}

std::optional<TraversalMessage> DecodeSignal(std::span<const std::byte> frame) {
  if (frame.size() > kMaxFrame) {
    return {};
  }
  Codec<true> codec{frame, {}};
  TraversalMessage m{};
  if (!codec.Message(m) || !codec.input.empty()) {
    return {};
  }
  return m;
}

}  // namespace p2p
