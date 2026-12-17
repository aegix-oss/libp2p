#include "p2p/stun/stun.h"

#include "base/coroutine/coroutine.h"
#include "base/random.h"

namespace p2p {

namespace coro = base::coro;

// One Binding transaction shares this state across all attempts. The waiting
// coroutine checks done both before and after waiting on the event.
struct Result {
  // Store the decoded response and the local address that received it.
  Reply reply;
  // Wake Bind on a matching reply or a receive failure.
  coro::Event ready;
  // Only the first response or receive error completes the transaction.
  bool done = false;
};

// A CHANGE-REQUEST may select an alternate success source. Errors may also
// come from the original request destination.
coro::Task<Reply> Bind(SharedUdpSocket::Ptr io,
                       Address target,
                       unsigned change,
                       Address expected,
                       int ms) {
  Message req;
  req.change = change;
  // Bound the initial retry interval and generate a fresh 96-bit transaction
  // ID. Invalid input and random source failures are not network timeouts.
  if (!io || ms < 1 || ms > 10000 || !target.port() || !expected.port() ||
      !base::FillSecureRandom(req.id).ok()) {
    co_return Reply{};
  }
  // The coroutine frame owns the request through all sends and retries.
  auto bytes = Encode(req);
  base::ConstBuffer buffer = bytes;
  base::Datagram packet{{&buffer, 1}, target};
  auto result = std::make_shared<Result>();
  // Concurrent probes share this socket. Let other subscribers inspect
  // replies that do not match both our expected source and transaction ID.
  // Subscribe before sending to catch fast replies. Priority 100 lets STUN
  // inspect packets before priority-zero channels. The local token keeps the
  // handler registered until this coroutine exits.
  auto subscription = io->RegisterPacketHandler(
      100,
      [result, target, expected, id = req.id](auto& d) {
        // Reject unrelated traffic before paying the cost of decoding.
        if (result->done || (d.peer != expected && d.peer != target)) {
          return false;
        }
        auto m = Decode(d.payload);
        if (!m || m->id != id) {
          return false;
        }
        // A server unable to change source reports 420 from the original
        // target. Only errors may bypass the expected success source.
        if (m->type == MessageType::BindingError) {
          result->reply.error = std::move(m->error);
        } else {
          if (m->type != MessageType::BindingSuccess || d.peer != expected ||
              (m->origin && m->origin != expected) ||
              m->mapped->host().family() != expected.host().family()) {
            return false;
          }
          result->reply = {std::move(m), *d.info.local_address};
        }
        result->done = true;
        result->ready.trigger();
        return true;
      },
      [result](auto) {
        // A socket error interrupts the transaction without a timeout.
        if (result->done) {
          return;
        }
        result->done = true;
        result->ready.trigger();
      });
  // Reuse the encoded request and ID across retries so a delayed response
  // to an earlier attempt can still complete this transaction.
  for (int i = 0; i < 3; i++) {
    auto sent = co_await io->async_send(packet);
    if (!sent.status.ok()) {
      co_return Reply{};
    }
    // A reply or receive error can arrive before send completion.
    if (result->done) {
      co_return result->reply;
    }
    // Start the response timer only after the send completes.
    // An expired timer alone advances the loop to the next attempt.
    co_await coro::anyOf(
        result->ready.get(),
        io->executor().WaitFor(base::TimeDelta::FromMilliseconds(ms << i)));
    if (result->done) {
      co_return result->reply;
    }
  }
  // Only exhaustion of all three waits counts as a timeout. Filter uses
  // this distinction when deciding whether to test a less restrictive change.
  co_return Reply{{}, {}, true};
}

}  // namespace p2p
