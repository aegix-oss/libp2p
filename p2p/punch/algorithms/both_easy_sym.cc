#include "p2p/punch/algorithms/algorithms.h"
namespace p2p::algorithms {
std::optional<ReverseRequest> RunBothEasyClient(Candidate& local,
                                                Candidate& remote,
                                                NatType own,
                                                NatType peer) {
  auto next = Predict(local.address, own);
  auto target = Predict(remote.address, peer);
  if (!next || !target) {
    return {};
  }
  local = {local.pair_id, *next, CandidateType::Predicted};
  remote = {remote.pair_id, *target, CandidateType::Predicted};
  return ReverseRequest{
      Operation::SendPunchPacketBothEasySym,
      SendPunchPacketBothEasySym{1, next->host(), next->port(), 0}};
}
std::optional<Candidate> RunBothEasyServer(
    const SendPunchPacketBothEasySym& job,
    uint64_t pair) {
  if (job.udp_socket_count != 1 || !job.public_ip.IsIPv4() ||
      !job.dst_port_num || job.wait_time_ms != 0) {
    return {};
  }
  // This field is already predicted by the sender.
  return Candidate{pair, Address(job.public_ip, job.dst_port_num),
                   CandidateType::Predicted};
}
}  // namespace p2p::algorithms
