#pragma once
#include "p2p/signalling/messages.h"
namespace p2p::algorithms {
// Pure per-method calculations. No I/O or transaction lifetime here.
struct ReverseRequest {
  Operation operation;
  TraversalPayload payload;
};
std::optional<Address> Predict(Address, NatType);

ReverseRequest RunConeClient(const Candidate&);

std::optional<Candidate> RunConeServer(const SendPunchPacketCone&, uint64_t);

ReverseRequest RunSymClient(const Candidate&, const Candidate&, NatType);

std::optional<Candidate> RunSymServer(const SendPunchPacketEasySym&,
                                      const Candidate&,
                                      NatType);

std::optional<ReverseRequest> RunBothEasyClient(Candidate&,
                                                Candidate&,
                                                NatType,
                                                NatType);

std::optional<Candidate> RunBothEasyServer(const SendPunchPacketBothEasySym&,
                                           uint64_t);

}  // namespace p2p::algorithms
