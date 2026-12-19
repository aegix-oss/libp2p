#include "p2p/punch/algorithms/algorithms.h"
namespace p2p::algorithms {
std::optional<Address> Predict(Address mapped, NatType type) {
  if (!mapped.host().IsIPv4() || !mapped.port()) {
    return {};
  }
  int port = mapped.port();
  if (type == NatType::SymmetricEasyInc) {
    ++port;
  } else if (type == NatType::SymmetricEasyDec) {
    --port;
  } else {
    return {};
  }
  if (port < 1 || port > 65535) {
    return {};
  }
  return Address(mapped.host(), static_cast<uint16_t>(port));
}

ReverseRequest RunSymClient(const Candidate& local,
                            const Candidate& remote,
                            NatType type) {
  return {Operation::SendPunchPacketEasySym,
          SendPunchPacketEasySym{remote.address,
                                 {local.address.host()},
                                 local.address.port(),
                                 1,
                                 type == NatType::SymmetricEasyInc}};
}
std::optional<Candidate> RunSymServer(const SendPunchPacketEasySym& job,
                                      const Candidate& listener,
                                      NatType type) {
  if (job.listener_mapped_addr != listener.address ||
      job.public_ips.size() != 1 || !job.public_ips.front().IsIPv4() ||
      !job.base_port_num || job.max_port_num != 1) {
    return {};
  }
  Address mapped(job.public_ips.front(), job.base_port_num);
  if (type == NatType::SymmetricEasyInc || type == NatType::SymmetricEasyDec) {
    if (job.is_incremental != (type == NatType::SymmetricEasyInc)) {
      return {};
    }
    auto next = Predict(mapped, type);
    if (!next) {
      return {};
    }
    return Candidate{listener.pair_id, *next, CandidateType::Predicted};
  }
  // A non-predictable NAT has no direction. The authenticated observation
  // can replace this mapping after the caller's address authorization.
  return Candidate{listener.pair_id, mapped, CandidateType::ServerReflexive};
}
}  // namespace p2p::algorithms
