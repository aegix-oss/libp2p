#include "p2p/punch/punch_connector.h"
namespace p2p {
namespace coro = base::coro;
using Reason = FailureReason;

bool PunchConnector::HandleMessage(PunchSignaling& signaling,
                                   PunchDecision decision,
                                   TraversalMessage m) {
  if (decision.method == PunchMethod::None || decision.active_peer == local_) {
    return false;
  }
  auto reject = [&](Reason reason) {
    signaling.Reply(m, TraversalError{reason});
    return false;
  };
  const bool selecting = m.type == Operation::SelectPunchListener;
  auto index = current_;
  if (selecting) {
    auto* req = std::get_if<SelectPunchListener>(&m.payload);
    if (!req || !rounds::Valid(req->pair_id)) {
      return reject(Reason::kInvalidCandidate);
    }
    index = rounds::Index(req->pair_id);
    if (index ? decision.method == PunchMethod::ConeToCone
              : decision.method != PunchMethod::ConeToCone &&
                    !decision.cone_first) {
      return reject(Reason::kUnsupported);
    }
    if (index > 1 && !multi_) {
      return reject(Reason::kUnsupported);
    }
    if (!inbox_[index].selection.message) {
      if (index < current_ || index > current_ + 1 ||
          (index > 1 &&
           (!inbox_[index - 1].batch.result ||
            !std::holds_alternative<PunchCompleted>(
                *inbox_[index - 1].batch.result) ||
            m.request_id <= inbox_[index - 1].batch.message->request_id))) {
        return reject(Reason::kInvalidCandidate);
      }
      // Reject before consuming the slot. A new request may retry after Busy.
      if (pool_.Full(index != 0 || req->force_new, req->prefer_port_mapping)) {
        return reject(Reason::kBusy);
      }
      if (index) {
        auto lease = lock_.TryLock();
        if (!lease) {
          return reject(Reason::kBusy);
        }
        reserved_ = std::move(lease);
        inbox_[index].method = decision.method;
      }
      current_ = index;
    }
  } else {
    // Batches without a pair ID use the associated selection's RPC sequence.
    for (unsigned i = 0; i <= current_; ++i) {
      auto& previous = inbox_[i].batch.message;
      if (previous && previous->request_id == m.request_id) {
        index = i;
        break;
      }
    }
  }
  return server_.Receive(signaling, inbox_[index], std::move(m));
}

void PunchConnector::Observe(SocketId socket, uint64_t pair, Address peer) {
  if (!rounds::Valid(pair)) {
    return;
  }
  auto& box = inbox_[rounds::Index(pair)];
  if (box.observed || box.listener_socket != socket || !box.selection.result) {
    return;
  }
  auto* reply = std::get_if<ListenerSelected>(&*box.selection.result);
  if (reply && reply->listener.pair_id == pair) {
    box.observed = peer;
  }
}

coro::Task<Reason> PunchConnector::Serve(PunchContext& punch,
                                         PunchDecision decision) {
  if (decision.method == PunchMethod::ConeToCone) {
    co_return co_await server_.Serve(punch, inbox_[0]);
  }
  if (decision.cone_first) {
    co_await coro::anyOf(server_.Serve(punch, inbox_[0]),
                         inbox_[1].selection.ready.get());
  }
  for (unsigned i = 1; i < (multi_ ? rounds::kCount : 2u); ++i) {
    co_await inbox_[i].selection.ready;
    auto lease = std::move(reserved_);
    auto result = co_await server_.Serve(punch, inbox_[i]);
    if (result != Reason::kNone) {
      co_return result;
    }
  }
  co_return Reason::kNone;
}

coro::Task<Reason> PunchConnector::Connect(PunchContext& punch,
                                           PunchDecision decision) {
  if (decision.method == PunchMethod::None) {
    co_return Reason::kUnsupported;
  }
  if (decision.active_peer != local_) {
    co_return co_await Serve(punch, decision);
  }
  auto& core = punch.core;
  const bool symmetric = decision.method != PunchMethod::ConeToCone;
  if (symmetric && decision.cone_first) {
    auto remaining =
        (core.deadline - base::Clock::Get()->Now()).ToMilliseconds();
    if (remaining >= 300) {
      auto window = base::TimeDelta::FromMilliseconds(
          remaining > 2400 ? 800 : remaining / 3);
      co_await coro::anyOf(client_.Attempt(punch, rounds::Pair(0),
                                           PunchMethod::ConeToCone, false),
                           core.executor.WaitFor(window));
    }
  }
  unsigned last = symmetric ? (multi_ ? rounds::kCount - 1 : 1) : 0;
  for (unsigned i = symmetric ? 1 : 0; i <= last; ++i) {
    for (unsigned retry = 0;; ++retry) {
      SymPunchLock::Lease lease;
      if (symmetric) {
        lease = co_await lock_.Lock();
      }
      if (!core.running() || base::Clock::Get()->Now() >= core.deadline) {
        co_return Reason::kCancelled;
      }
      auto reason = co_await client_.Attempt(punch, rounds::Pair(i, retry),
                                             decision.method, i == last);
      lease.reset();
      if (reason == Reason::kNone) {
        break;
      }
      if (reason != Reason::kBusy || retry >= rounds::kRetries) {
        co_return reason;
      }
      auto delay = base::TimeDelta::FromMilliseconds(100 << retry);
      if (base::Clock::Get()->Now() + delay >= core.deadline) {
        co_return Reason::kTimeout;
      }
      co_await core.executor.WaitFor(delay);
    }
  }
  co_return Reason::kNone;
}
}  // namespace p2p
