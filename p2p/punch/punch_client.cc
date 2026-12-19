#include "p2p/punch/punch_client.h"
#include "p2p/punch/algorithms/algorithms.h"
#include "p2p/punch/punch_mapping.h"
#include "p2p/punch/punch_round.h"

namespace p2p {
namespace coro = base::coro;

coro::Task<FailureReason> PunchClient::Attempt(PunchContext& punch,
                                               uint64_t pair_id,
                                               PunchMethod method,
                                               bool last_round) {
  auto result = co_await punch.signaling.async_request(
      punch.core.executor, Operation::SelectPunchListener,
      SelectPunchListener{pair_id, method != PunchMethod::ConeToCone,
                          method != PunchMethod::EasySymToEasySym},
      punch.core.deadline);
  if (auto error = std::get_if<TraversalError>(&result)) {
    co_return error->reason;
  }
  auto remote = std::get<ListenerSelected>(result).listener;
  if (remote.pair_id != pair_id ||
      remote.type != CandidateType::ServerReflexive ||
      !punch.Allows(remote.address) || !punch.core.running()) {
    co_return FailureReason::kInvalidCandidate;
  }
  auto id = punch.core.OpenSocket(punch.ip);
  if (!id.ok()) {
    co_return FailureReason::kSocketError;
  }
  auto io = punch.core.pool.Find(*id);
  auto mapped = co_await ResolveMapping(punch, io, rounds::Index(pair_id),
                                        method == PunchMethod::ConeToCone);
  if (!mapped) {
    co_return FailureReason::kInvalidCandidate;
  }
  Candidate local{pair_id, *mapped, CandidateType::ServerReflexive};
  std::optional<algorithms::ReverseRequest> request;
  switch (method) {
    case PunchMethod::ConeToCone:
      request = algorithms::RunConeClient(local);
      break;
    case PunchMethod::SymToCone:
      request = algorithms::RunSymClient(local, remote, punch.local_nat);
      break;
    case PunchMethod::EasySymToEasySym:
      request = algorithms::RunBothEasyClient(local, remote, punch.local_nat,
                                              punch.remote_nat);
      break;
    case PunchMethod::None:
      co_return FailureReason::kUnsupported;
  }
  if (!request || !punch.core.running() ||
      (remote.type == CandidateType::Predicted &&
       !punch.Allows(remote.address))) {
    co_return FailureReason::kInvalidCandidate;
  }
  if (!punch.activate(*id, local, remote, method)) {
    co_return FailureReason::kSocketError;
  }

  // The first datagram can arrive before the reverse request. Keep sending
  // independently of RPC completion until the parent selects a core.
  co_await punch.core.probe(pair_id);
  co_return co_await RequestReverse(punch, pair_id, request->operation,
                                    std::move(request->payload), last_round);
}

coro::Task<void> PunchClient::RepeatProbes(PunchContext& punch,
                                           uint64_t pair_id) {
  // Attempt has already sent the first probe on this mapping.
  while (punch.core.running()) {
    co_await punch.core.executor.WaitFor(
        base::TimeDelta::FromMilliseconds(100));
    if (punch.core.running()) {
      co_await punch.core.probe(pair_id);
    }
  }
}

coro::Task<FailureReason> PunchClient::RequestReverse(PunchContext& punch,
                                                      uint64_t pair_id,
                                                      Operation operation,
                                                      TraversalPayload request,
                                                      bool last_round) {
  FailureReason reason = FailureReason::kNone;
  co_await coro::RunTaskGroup([&](coro::TaskGroup& probes) -> coro::Task<void> {
    probes.Spawn(&PunchClient::RepeatProbes, std::ref(punch), pair_id);
    auto response = co_await punch.signaling.async_request(
        punch.core.executor, operation, std::move(request),
        punch.core.deadline);
    if (auto error = std::get_if<TraversalError>(&response)) {
      reason = error->reason;
    }
    // Keep ordinary probes alive for the full window owned by the connector.
    // A completed intermediate symmetric batch can advance immediately.
    if (reason != FailureReason::kNone ||
        (!last_round && operation != Operation::SendPunchPacketCone)) {
      probes.Cancel();
    }
    // A successful RPC only confirms batch completion. Leave final retries
    // running until the parent observes UDP verification or cancels this
    // attempt.
  });
  co_return reason;
}

}  // namespace p2p
