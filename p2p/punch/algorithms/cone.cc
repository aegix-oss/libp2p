#include "p2p/punch/algorithms/algorithms.h"
namespace p2p::algorithms {
ReverseRequest RunConeClient(const Candidate& local) {
  return {Operation::SendPunchPacketCone,
          SendPunchPacketCone{local.pair_id, local.address}};
}
std::optional<Candidate> RunConeServer(const SendPunchPacketCone& batch,
                                       uint64_t pair) {
  if (batch.pair_id != pair || batch.packets_per_batch != 1 ||
      batch.batches < 1 || batch.batches > 16 || batch.interval_ms < 50 ||
      batch.interval_ms > 500) {
    return {};
  }
  return Candidate{pair, batch.dest_addr, CandidateType::ServerReflexive};
}
}  // namespace p2p::algorithms
