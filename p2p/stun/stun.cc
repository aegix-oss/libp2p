#include "p2p/stun/stun.h"

#include "base/coroutine/coroutine.h"
#include "base/random.h"

namespace p2p {

namespace coro = base::coro;

struct Result {
  Reply reply;
  coro::Event ready;
  bool failed = false;
};

static base::Status Send(SharedUdpSocket& io,
                         Address to,
                         const std::shared_ptr<std::vector<std::byte>>& bytes,
                         std::weak_ptr<Result> pending = {}) {
  base::ConstBuffer buffer = *bytes;
  base::Datagram d{{&buffer, 1}, to};
  // The send queue borrows payload bytes. Keep them alive through completion
  // even if the caller has already timed out or cancelled the transaction.
  return io.SendBatch({&d, 1}, [bytes, pending](base::SendBatchResult r) {
    if (!r.status.ok()) {
      if (auto p = pending.lock()) {
        p->failed = true;
        p->ready.trigger();
      }
    }
  });
}

coro::Task<Reply> Bind(SharedUdpSocket::Ptr io,
                       Address target,
                       unsigned change,
                       Address expected,
                       int ms) {
  Message req;
  req.change = change;
  if (!io || ms < 1 || ms > 10000 || !target.port() || !expected.port() ||
      !base::FillSecureRandom(req.id).ok()) {
    co_return Reply{};
  }
  auto bytes = std::make_shared<std::vector<std::byte>>(Encode(req));
  auto result = std::make_shared<Result>();
  // Concurrent probes share this socket. Let other subscribers inspect
  // replies that do not match both our expected source and transaction ID.
  auto subscription = io->RegisterPacketHandler(
      100,
      [result, expected, id = req.id](auto& d) {
        if (d.peer != expected) {
          return false;
        }
        auto m = Decode(d.payload);
        if (!m || !m->response || m->id != id ||
            (m->origin && m->origin != expected) ||
            m->mapped->host().family() != expected.host().family()) {
          return false;
        }
        result->reply = {m, *d.info.local_address};
        result->ready.trigger();
        return true;
      },
      [result](auto) {
        result->failed = true;
        result->ready.trigger();
      });
  // Reuse the encoded request and ID across retries so a delayed response
  // to an earlier attempt can still complete this transaction.
  for (int i = 0; i < 3; i++) {
    if (!Send(*io, target, bytes, result).ok()) {
      co_return Reply{};
    }
    co_await coro::anyOf(
        result->ready.get(),
        io->executor().WaitFor(base::TimeDelta::FromMilliseconds(ms << i)));
    if (result->failed || result->reply.message) {
      co_return result->reply;
    }
  }
  co_return Reply{{}, {}, true};
}

base::Status StunServer::Start(std::vector<SharedUdpSocket::Ptr> sockets) {
  if (!sockets_.empty() || (sockets.size() != 1 && sockets.size() != 4)) {
    return base::InvalidArgumentError("expected one or four sockets");
  }
  std::vector<std::weak_ptr<SharedUdpSocket>> weak;
  for (auto& s : sockets) {
    if (!s || s->local().host() == base::IpAddress::Any4() ||
        s->local().host() == base::IpAddress::Any6()) {
      return base::InvalidArgumentError("bind concrete addresses");
    }
    weak.push_back(s);
  }
  if (sockets.size() == 4) {
    auto a = sockets[0]->local(), b = sockets[3]->local();
    if (a.host() == b.host() || a.port() == b.port() ||
        a.host().family() != b.host().family() ||
        sockets[1]->local() != Address(a.host(), b.port()) ||
        sockets[2]->local() != Address(b.host(), a.port())) {
      return base::InvalidArgumentError("invalid RFC 5780 endpoints");
    }
  }
  sockets_ = std::move(sockets);
  for (size_t i = 0; i < weak.size(); ++i) {
    subscriptions_.push_back(
        sockets_[i]->RegisterPacketHandler(100, [weak, i](auto& d) {
          auto m = Decode(d.payload);
          if (!m || m->response) {
            return false;
          }
          if (m->change && weak.size() == 1) {
            return true;
          }
          // In [A:p, A:q, B:p, B:q], bit 0 selects the port and bit 1 the IP.
          // Shift the CHANGE-REQUEST flags into those positions and toggle
          // them.
          auto out = weak[i ^ (m->change >> 1)].lock();
          if (!out) {
            return true;
          }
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
            reply.origin = out->local();
          }
          (void)Send(*out, d.peer,
                     std::make_shared<std::vector<std::byte>>(Encode(reply)));
          return true;
        }));
  }
  return base::Status();
}
}  // namespace p2p
