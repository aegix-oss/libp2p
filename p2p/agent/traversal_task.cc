#include "p2p/agent/traversal_task.h"
#include "p2p/punch/punch_policy.h"

#include "base/logging.h"
#include "base/random.h"

namespace p2p::detail {
namespace coro = base::coro;
using Reason = FailureReason;

bool ConfirmationReplay::Handle(const base::ReceivedDatagram& d) {
  if (!IsHandshakePacket(d.payload)) {
    return false;
  }
  // Replay handlers share a listener. Avoid decoding unrelated peers'
  // control packets or reading the clock for ordinary traffic.
  if (d.peer != peer) {
    return false;
  }
  if (!responder) {
    return true;
  }
  auto m = DecodeHandshakePacket(d.payload);
  if (!m || m->type != HandshakePacketType::Confirm ||
      m->transaction != ack.transaction || m->token != ack.token ||
      m->pair_id != ack.pair_id || m->value != ack.value) {
    return true;
  }
  auto now = base::Clock::Get()->Now();
  if (now >= expires || now < next) {
    return true;
  }
  if (auto io = socket.lock()) {
    next = now + base::TimeDelta::FromMilliseconds(50);
    // The pool has already released the winning socket. Retain only this
    // send's socket and values, never the callback's borrowed datagram.
    io->executor().Spawn([io, peer = peer, ack = ack]() -> coro::Task<void> {
      auto bytes = EncodeHandshakePacket(ack);
      base::ConstBuffer buffer = bytes;
      base::Datagram packet{{&buffer, 1}, peer};
      co_await io->async_send(packet);
    });
  }
  return true;
}

coro::Task<void> ConfirmationReplay::Expire(
    base::Executor* e,
    SharedUdpSocket::Subscription token,
    std::shared_ptr<coro::Event> closed) {
  co_await coro::anyOf(closed->get(),
                       e->WaitFor(base::TimeDelta::FromSeconds(30)));
  token.reset();
}

}  // namespace p2p::detail

namespace p2p {
namespace coro = base::coro;
using Reason = FailureReason;
using detail::CandidatePair;
using detail::ConfirmationReplay;

TraversalTask::TraversalTask(PeerId remote,
                             TransactionId local_id,
                             SessionToken session,
                             TraversalServices deps)
    : peer(remote),
      connector(deps.config.local_peer_id, deps.listeners, deps.sym_lock),
      id(local_id),
      wire(local_id),
      token(session),
      pool(local_id, kMaxSockets),
      deadline(start + deps.config.connect_timeout),
      services(deps) {
  // ACK coroutines borrow references
  // to these pairs, so appending a mapped pair must never reallocate.
  candidate_pairs.reserve(kMaxPairs);
  LOGI("TraversalTask constructed: tx={}", id.ToString());
}

TraversalTask::~TraversalTask() {
  LOGI("TraversalTask destroyed: tx={} attempts={} sent={} published={}",
       id.ToString(), attempts_, sent_packets, published);
}

bool TraversalTask::live() const {
  return error == Reason::kNone && !published &&
         base::Clock::Get()->Now() < deadline;
}

void TraversalTask::Fail(Reason reason) {
  if (error == Reason::kNone && !published) {
    error = reason;
    // Interrupt STUN gathering immediately instead of waiting for its next
    // retry.
    aborted.trigger();
  }
}

CandidatePair* TraversalTask::FindPair(uint64_t pair_id) {
  for (auto& pair : candidate_pairs) {
    if (pair.local.pair_id == pair_id) {
      return &pair;
    }
  }
  return nullptr;
}

bool TraversalTask::HandleHandshakePacket(
    coro::TaskGroup& replies,
    SocketId socket,
    const base::ReceivedDatagram& datagram,
    const std::function<bool(Address)>& allow) {
  // The subscription has already checked the magic and size. A foreign
  // transaction must fall through to the next handler on a shared listener.
  if (!MatchesHandshakeTransaction(datagram.payload, wire)) {
    return false;
  }
  auto m = DecodeHandshakePacket(datagram.payload);
  if (!m || !negotiated || m->token != token || !live()) {
    return true;
  }
  auto* pair = FindPair(m->pair_id);
  if (!pair && m->type == HandshakePacketType::Probe &&
      ValidAddress(datagram.peer)) {
    connector.Observe(socket, m->pair_id, datagram.peer);
  }
  if (!pair || !pair->enabled || pair->socket != socket) {
    return true;
  }
  auto index = static_cast<size_t>(pair - candidate_pairs.data());
  if (selected_pair_index && *selected_pair_index != index) {
    return true;
  }
  auto& check = pair->check;
  // Authorize a changed source port before pinning the first observed address.
  if (m->type == HandshakePacketType::Probe) {
    if (datagram.peer != check.peer() &&
        (datagram.peer.host() != check.peer().host() ||
         !allow(datagram.peer))) {
      return true;
    }
    if (check.OnProbe(datagram.peer, m->value)) {
      replies.Spawn(&TraversalTask::Send, this, std::ref(*pair),
                    HandshakePacketType::Ack, m->value);
    }
  } else if (m->type == HandshakePacketType::Ack) {
    check.OnAck(datagram.peer, m->value);
  } else if (datagram.peer == check.peer() && check.verified()) {
    // Reserve the route before acknowledging Confirm so the first data packet
    // can be queued.
    if (!initiator && m->type == HandshakePacketType::Confirm &&
        Prepare(index, m->value)) {
      replies.Spawn(&TraversalTask::Send, this, std::ref(*pair),
                    HandshakePacketType::ConfirmAck, nonce_);
    } else if (initiator && m->type == HandshakePacketType::ConfirmAck &&
               selected_pair_index && nonce_ == m->value) {
      confirmed.trigger();
    }
  }
  // Probe and Ack may arrive in either order. Wake the initiator only
  // after both observations refer to the same peer address.
  if (initiator && !selected_pair_index && check.verified()) {
    verified.trigger();
  }
  return true;
}

coro::Task<void> TraversalTask::Confirm(base::Executor& executor) {
  if (!live()) {
    co_return;
  }
  // Honor the negotiated candidate order if several pairs verified together.
  Challenge nonce;
  if (!base::FillSecureRandom(nonce.bytes).ok()) {
    LOGE("Confirmation nonce generation failed: tx={}", id.ToString());
    Fail(Reason::kSocketError);
    co_return;
  }
  for (size_t i = 0; i < candidate_pairs.size(); ++i) {
    auto& pair = candidate_pairs[i];
    if (pair.enabled && pair.check.verified() && Prepare(i, nonce)) {
      // Lock the route and nonce across retries, even if another pair verifies.
      while (live() && !confirmed.triggered()) {
        co_await Send(pair, HandshakePacketType::Confirm, nonce);
        if (confirmed.triggered()) {
          break;
        }
        co_await coro::anyOf(
            confirmed.get(),
            executor.WaitFor(base::TimeDelta::FromMilliseconds(100)));
      }
      co_return;
    }
  }
}

void TraversalTask::InstallReplay() {
  auto& pair = candidate_pairs[*selected_pair_index];
  auto io = pool.Find(pair.socket);
  auto replay = std::make_shared<ConfirmationReplay>();
  replay->socket = io;
  replay->peer = pair.check.peer();
  replay->ack = {HandshakePacketType::ConfirmAck, wire, token,
                 pair.local.pair_id, nonce_};
  replay->responder = !initiator;
  replay->expires =
      base::Clock::Get()->Now() + base::TimeDelta::FromMilliseconds(30000);
  auto subscription = io->RegisterPacketHandler(
      80, [replay](const auto& d) { return replay->Handle(d); });
  io->executor().Spawn(ConfirmationReplay::Expire, &io->executor(),
                       std::move(subscription), io->closed_event());
}

void TraversalTask::Subscribe(SocketId socket,
                              coro::TaskGroup& replies,
                              std::function<bool(Address)> allow) {
  auto weak_task = weak_from_this();
  subscriptions.push_back(pool.Find(socket)->RegisterPacketHandler(
      90,
      [weak_task, socket, &replies, allow](const auto& datagram) {
        // Most packets on a reused port are channel data. Reject them
        // before taking a shared reference to the transaction.
        if (!IsHandshakePacket(datagram.payload)) {
          return false;
        }
        auto task = weak_task.lock();
        return task &&
               task->HandleHandshakePacket(replies, socket, datagram, allow);
      },
      [weak_task, socket](auto) {
        if (auto task = weak_task.lock()) {
          for (auto& pair : task->candidate_pairs) {
            if (pair.socket == socket) {
              pair.enabled = false;
            }
          }
          if (task->selected_pair_index &&
              task->candidate_pairs[*task->selected_pair_index].socket ==
                  socket) {
            task->Fail(Reason::kSocketError);
          }
        }
      }));
}

bool TraversalTask::Activate(SocketId socket,
                             Candidate local,
                             Candidate remote,
                             PunchMethod method) {
  if (!live() || candidate_pairs.size() >= kMaxPairs ||
      FindPair(local.pair_id)) {
    return false;
  }
  CandidatePair pair;
  pair.socket = socket;
  pair.local = local;
  pair.remote = remote;
  pair.punch_method = method;
  if (!pair.check.Start(remote.address).ok()) {
    return false;
  }
  pair.enabled = true;
  candidate_pairs.push_back(std::move(pair));
  return true;
}

coro::Task<void> TraversalTask::Probe(uint64_t pair_id) {
  auto* pair = FindPair(pair_id);
  if (pair && pair->enabled) {
    co_await Send(*pair, HandshakePacketType::Probe, pair->check.challenge());
  }
}

// Charge retries and failed submissions to the transaction without creating a
// second send queue.
coro::Task<void> TraversalTask::Send(CandidatePair& pair,
                                     HandshakePacketType type,
                                     Challenge value) {
  if (!live()) {
    co_return;
  }
  if (attempts_ >= kSendBudget) {
    Fail(Reason::kProbeBudgetExhausted);
    co_return;
  }
  ++attempts_;
  auto packet =
      EncodeHandshakePacket({type, wire, token, pair.local.pair_id, value});
  // The encoded array is owned by this frame through async_send completion.
  auto status =
      co_await pool.async_send(id, pair.socket, pair.check.peer(), packet);
  if (status.ok()) {
    ++sent_packets;
    if (type == HandshakePacketType::ConfirmAck && live()) {
      confirmed.trigger();
    }
  }
}

// Reserve the address pair and channel ID before committing. Destroying pending
// rolls back the route.
bool TraversalTask::Prepare(size_t i, Challenge nonce) {
  if (selected_pair_index) {
    return *selected_pair_index == i && nonce_ == nonce;
  }
  auto& pair = candidate_pairs[i];
  auto io = pool.Find(pair.socket);
  auto ch =
      TransportChannel::Create(io, io->local(), pair.check.peer(), channel_id);
  if (!ch.ok()) {
    LOGE("Channel reservation failed: tx={} pair={} error={}", id.ToString(),
         pair.local.pair_id, ch.status().ToString());
    Fail(Reason::kPathValidationFailed);
    return false;
  }
  pending = std::move(*ch);
  selected_pair_index = i;
  LOGD("Candidate pair selected: tx={} pair={} socket={} role={}",
       id.ToString(), pair.local.pair_id, pair.socket.value,
       initiator ? "initiator" : "responder");
  nonce_ = nonce;
  return true;
}

}  // namespace p2p
