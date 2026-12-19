#pragma once
#include "p2p/punch/punch_context.h"

namespace p2p {

class PunchClient {
 public:
  // The peer's listener must be ready before opening our mapped socket.
  base::coro::Task<FailureReason> Attempt(PunchContext&,
                                          uint64_t pair_id,
                                          PunchMethod,
                                          bool last_round);

 private:
  static base::coro::Task<void> RepeatProbes(PunchContext&, uint64_t pair_id);
  static base::coro::Task<FailureReason> RequestReverse(PunchContext&,
                                                        uint64_t,
                                                        Operation,
                                                        TraversalPayload,
                                                        bool last_round);
};

}  // namespace p2p
