#include "p2p/stun/stun.h"

#include "base/coroutine/coroutine.h"
#include "base/random.h"

namespace p2p {

namespace coro = base::coro;

// One Binding transaction shares this state across all attempts. The waiting
// coroutine inspects the reply and the failure flag after the event fires.
struct Result {
  // Store the decoded response and the local address that received it.
  Reply reply;
  // Wake Bind on a matching reply or an asynchronous I/O failure.
  coro::Event ready;
  // Distinguish an I/O failure from a timer expiring without a reply.
  bool failed = false;
};

// Submit one encoded request or response. The return status covers queue
// admission only. A client transaction also needs asynchronous send errors.
static base::Status Send(SharedUdpSocket& io,
                         Address to,
                         const std::shared_ptr<std::vector<std::byte>>& bytes,
                         std::weak_ptr<Result> pending = {}) {
  base::ConstBuffer buffer = *bytes;
  base::Datagram d{{&buffer, 1}, to};
  // The send queue borrows payload bytes. Keep them alive through completion
  // even if the caller has already timed out or cancelled the transaction.
  return io.SendBatch({&d, 1}, [bytes, pending](base::SendBatchResult r) {
    // A successful send still needs a reply. Only an error wakes the waiter
    // here. Server replies and expired transactions have no pending waiter.
    if (!r.status.ok()) {
      if (auto p = pending.lock()) {
        p->failed = true;
        p->ready.trigger();
      }
    }
  });
}

// Send to target but match replies from expected. A CHANGE-REQUEST can
// select a different reply IP, port, or both during NAT filtering tests.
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
  // Encode once. Every attempt sends exactly the same bytes.
  auto bytes = std::make_shared<std::vector<std::byte>>(Encode(req));
  auto result = std::make_shared<Result>();
  // Concurrent probes share this socket. Let other subscribers inspect
  // replies that do not match both our expected source and transaction ID.
  // Subscribe before sending to catch fast replies. Priority 100 lets STUN
  // inspect packets before priority-zero channels. The local token keeps the
  // handler registered until this coroutine exits.
  auto subscription = io->RegisterPacketHandler(
      100,
      [result, expected, id = req.id](auto& d) {
        // Reject unrelated traffic before paying the cost of decoding.
        if (d.peer != expected) {
          return false;
        }
        auto m = Decode(d.payload);
        // Decode guarantees a mapped address for a successful response.
        // Check the ID because several requests may expect the same source.
        // If present, RESPONSE-ORIGIN must also agree with the UDP source.
        if (!m || !m->response || m->id != id ||
            (m->origin && m->origin != expected) ||
            m->mapped->host().family() != expected.host().family()) {
          return false;
        }
        // Save the receiving interface's local address separately from
        // the public mapping observed by the server. Publish both before
        // waking the coroutine, which may resume immediately.
        result->reply = {m, *d.info.local_address};
        result->ready.trigger();
        return true;
      },
      [result](auto) {
        // A socket error interrupts the transaction without a timeout.
        result->failed = true;
        result->ready.trigger();
      });
  // Reuse the encoded request and ID across retries so a delayed response
  // to an earlier attempt can still complete this transaction.
  for (int i = 0; i < 3; i++) {
    if (!Send(*io, target, bytes, result).ok()) {
      co_return Reply{};
    }
    // Wait for a reply or failure for up to ms, 2*ms, then 4*ms.
    // An expired timer alone advances the loop to the next attempt.
    co_await coro::anyOf(
        result->ready.get(),
        io->executor().WaitFor(base::TimeDelta::FromMilliseconds(ms << i)));
    if (result->failed || result->reply.message) {
      co_return result->reply;
    }
  }
  // Only exhaustion of all three waits counts as a timeout. Filter uses
  // this distinction when deciding whether to test a less restrictive change.
  co_return Reply{{}, {}, true};
}

// One socket serves ordinary Binding requests. Four sockets also support
// changing the source IP and port independently for behavior discovery.
base::Status StunServer::Start(std::vector<SharedUdpSocket::Ptr> sockets) {
  if (!sockets_.empty() || (sockets.size() != 1 && sockets.size() != 4)) {
    return base::InvalidArgumentError("expected one or four sockets");
  }
  // Validate every address before installing any handler. Callbacks borrow
  // the sockets through weak references so they cannot prolong socket lifetime.
  std::vector<std::weak_ptr<SharedUdpSocket>> weak;
  for (auto& s : sockets) {
    if (!s || s->local().host() == base::IpAddress::Any4() ||
        s->local().host() == base::IpAddress::Any6()) {
      return base::InvalidArgumentError("bind concrete addresses");
    }
    weak.push_back(s);
  }
  if (sockets.size() == 4) {
    // Require the exact order [A:p, A:q, B:p, B:q]. The two index bits
    // then identify the selected IP and port relative to the first socket.
    auto a = sockets[0]->local(), b = sockets[3]->local();
    if (a.host() == b.host() || a.port() == b.port() ||
        a.host().family() != b.host().family() ||
        sockets[1]->local() != Address(a.host(), b.port()) ||
        sockets[2]->local() != Address(b.host(), a.port())) {
      return base::InvalidArgumentError("invalid RFC 5780 endpoints");
    }
  }
  // Retain both the sockets and the subscription tokens for the service.
  // Each handler remembers the index of the socket that received the request.
  sockets_ = std::move(sockets);
  for (size_t i = 0; i < weak.size(); ++i) {
    subscriptions_.push_back(
        sockets_[i]->RegisterPacketHandler(100, [weak, i](auto& d) {
          auto m = Decode(d.payload);
          // Leave responses and unrelated packets for other handlers.
          if (!m || m->response) {
            return false;
          }
          if (m->change && weak.size() == 1) {
            // A single socket cannot honor a source change. Consume the
            // request without sending a misleading ordinary reply.
            return true;
          }
          // In [A:p, A:q, B:p, B:q], bit 0 selects the port and bit 1 the IP.
          // Shift the CHANGE-REQUEST flags into those positions and toggle
          // them.
          auto out = weak[i ^ (m->change >> 1)].lock();
          if (!out) {
            return true;
          }
          // Echo the transaction ID. The client's observed UDP source
          // becomes XOR-MAPPED-ADDRESS regardless of the reply socket.
          Message reply;
          reply.response = true;
          reply.id = m->id;
          reply.mapped = d.peer;
          if (weak.size() == 4) {
            // OTHER-ADDRESS is opposite the request destination on both axes,
            // even when the response itself leaves through a different socket.
            auto other = weak[i ^ 3].lock();
            if (!other) {
              return true;
            }
            reply.other = other->local();
            // RESPONSE-ORIGIN describes the actual sending socket.
            reply.origin = out->local();
          }
          // The server does not retry responses. A client retry
          // arrives as another independent Binding request.
          (void)Send(*out, d.peer,
                     std::make_shared<std::vector<std::byte>>(Encode(reply)));
          return true;
        }));
  }
  return base::Status();
}
}  // namespace p2p
