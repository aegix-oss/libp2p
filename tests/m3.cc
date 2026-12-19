#include "m3.h"

#include <cstdlib>
#include <iostream>

#include "p2p/core/handshake.h"
#include "p2p/nat/nat_collector.h"
#include "p2p/punch/algorithms/algorithms.h"
#include "p2p/punch/punch_connector.h"
#include "p2p/punch/punch_context.h"
#include "p2p/punch/punch_listener.h"
#include "p2p/punch/punch_policy.h"
#include "p2p/socket_pool/socket_pool.h"

#define CHECK(x)                                                               \
  do {                                                                         \
    if (!(x)) {                                                                \
      std::cerr << "check failed " << #x << " line " << __LINE__ << std::endl; \
      std::abort();                                                            \
    }                                                                          \
  } while (false)

namespace m3 {
using namespace p2p;
namespace coro = base::coro;
using IO = SharedUdpSocket;

base::IpAddress Ip(const char* name = "127.0.0.1") {
  base::IpAddress ip;
  CHECK(ip.FromString(name));
  return ip;
}

void Policy() {
  using enum NatType;
  CHECK(!algorithms::Predict({Ip(), 65535}, SymmetricEasyInc));
  CHECK(!algorithms::Predict({Ip(), 1}, SymmetricEasyDec));
  CHECK(!algorithms::Predict({Ip(), 5000}, Symmetric));
  CHECK(algorithms::Predict({Ip(), 5000}, SymmetricEasyInc) ==
        Address(Ip(), 5001));
  CHECK(algorithms::Predict({Ip(), 5000}, SymmetricEasyDec) ==
        Address(Ip(), 4999));
  const NatType types[] = {OpenInternet, FullCone, SymmetricEasyInc, Symmetric,
                           Unknown};
  const char* enabled[] = {"-----", "-C--C", "-SE-S", "-S--S", "CC--C"};
  const char* disabled[] = {"-----", "-C--C", "CC--C", "CC--C", "CC--C"};
  for (int i = 0; i < 5; ++i) {
    for (int j = 0; j < 5; ++j) {
      for (bool sym : {false, true}) {
        auto method = PunchPolicy::Method(types[i], types[j], sym);
        CHECK("-CSE"[static_cast<int>(method)] ==
              (sym ? enabled : disabled)[i][j]);
      }
    }
  }
  for (auto type : {NoPat, Restricted, PortRestricted}) {
    CHECK(PunchPolicy::Method(type, FullCone, true) == PunchMethod::ConeToCone);
  }
  CHECK(PunchPolicy::Method(SymUdpFirewall, FullCone, true) ==
        PunchMethod::SymToCone);
  PeerId a, b;
  a.bytes[0] = std::byte{2};
  b.bytes[0] = std::byte{1};
  PunchCapabilities cone{FullCone, true, true, true};
  PunchCapabilities easy{SymmetricEasyDec, true, true, true};
  auto reverse = PunchPolicy::Select(a, cone, b, easy);
  CHECK(reverse.active_peer == b && reverse.method == PunchMethod::SymToCone &&
        reverse.cone_first);
  CHECK(PunchPolicy::Select(a, easy, b, easy).active_peer == b);
  CHECK(PunchPolicy::Select(b, easy, a, easy).active_peer == b);
  easy.try_cone_before_sym = false;
  CHECK(!PunchPolicy::Select(a, cone, b, easy).cone_first);
  PunchCapabilities open{OpenInternet, true}, unknown{Unknown, true};
  CHECK(PunchPolicy::Select(a, open, b, unknown).active_peer == b);
  CHECK(PunchPolicy::Select(a, unknown, b, open).active_peer == a);
  CHECK(PunchPolicy::Select(a, open, b, open).method == PunchMethod::None);
  CHECK(PunchPolicy::Select(a, unknown, b, unknown).active_peer == a);
  easy.single_sym = false;
  CHECK(PunchPolicy::Select(a, cone, b, easy).method ==
        PunchMethod::ConeToCone);
  CHECK(NatCollector::Interval(Symmetric, false) ==
        base::TimeDelta::FromSeconds(10));
  CHECK(NatCollector::Interval(Symmetric, true) ==
        base::TimeDelta::FromSeconds(600));
  CHECK(NatCollector::Interval(Unknown, true) ==
        base::TimeDelta::FromSeconds(10));
}

void Codec() {
  HandshakePacket p{
      HandshakePacketType::Probe, {}, {}, 0x0102030405060708ULL, {}};
  p.transaction.bytes[0] = std::byte{1};
  p.token.bytes[0] = std::byte{2};
  p.value.bytes[0] = std::byte{3};
  for (auto kind :
       {HandshakePacketType::Probe, HandshakePacketType::Ack,
        HandshakePacketType::Confirm, HandshakePacketType::ConfirmAck}) {
    p.type = kind;
    auto b = EncodeHandshakePacket(p);
    CHECK(b.size() == 66 && b[9] == std::byte{66} && b[42] == std::byte{1} &&
          b[49] == std::byte{8});
    CHECK(MatchesHandshakeTransaction(b, p.transaction));
    auto foreign = p.transaction;
    foreign.bytes.back() = std::byte{7};
    CHECK(!MatchesHandshakeTransaction(b, foreign));
    auto decoded = DecodeHandshakePacket(b);
    CHECK(decoded && decoded->transaction == p.transaction &&
          decoded->token == p.token && decoded->value == p.value &&
          decoded->type == kind && decoded->pair_id == p.pair_id);
    for (size_t i = 0; i < b.size(); ++i) {
      CHECK(!MatchesHandshakeTransaction(base::ConstBuffer(b).first(i),
                                         p.transaction));
      CHECK(!DecodeHandshakePacket(base::ConstBuffer(b).first(i)));
    }
    for (int i : {0, 4, 5, 6, 7, 8, 9}) {
      auto bad = b;
      bad[i] = std::byte{255};
      CHECK(!DecodeHandshakePacket(bad));
    }
  }
  ConnectivityCheck check;
  Address a{Ip(), 2000}, b{Ip(), 2001};
  CHECK(check.Start(a).ok());
  check.OnAck(a, check.challenge());
  CHECK(!check.verified());
  CHECK(!check.OnProbe({Ip("127.0.0.2"), 2000}, p.value));
  CHECK(check.OnProbe(b, p.value) && !check.verified());
  check.OnAck(a, check.challenge());
  check.OnAck(b, p.value);
  CHECK(!check.verified());
  check.OnAck(b, check.challenge());
  CHECK(check.verified() && !check.OnProbe(a, p.value) && check.peer() == b);
  auto old = check.challenge();
  CHECK(check.Start(a).ok() && !check.verified());
  CHECK(!check.OnProbe(a, check.challenge()) && !check.OnProbe(a, {}));
  CHECK(check.OnProbe(a, p.value) && check.OnProbe(a, p.value));
  check.OnAck(a, old);
  CHECK(!check.verified());
  check.OnAck(a, check.challenge());
  CHECK(check.verified());
  CHECK(!check.Start({}).ok() && !check.verified());
  CHECK(!check.OnProbe(a, p.value));
}

IO::Ptr Open(base::Executor& e) {
  auto io = IO::Open(e, {Ip(), 0}, {}, std::make_shared<PendingBudget>());
  CHECK(io.ok());
  return *io;
}

void Relay::Start(base::Executor& e) {
  io = Open(e);
  sub = io->RegisterPacketHandler(1, [this](const auto& d) {
    if (d.peer != a && d.peer != b) {
      return false;
    }
    if (one_way && d.peer == b) {
      return true;
    }
    auto m = DecodeHandshakePacket(d.payload);
    if (!m) {
      return true;
    }
    if (m->type == HandshakePacketType::Confirm) {
      ++confirm;
      if (confirm == 1) {
        selected = m->value;
        return true;
      }
      CHECK(m->value == selected);
    }
    if (m->type == HandshakePacketType::ConfirmAck) {
      CHECK(m->value == selected);
      if (++ack == 1) {
        // An application datagram can arrive before the retried confirmation.
        auto bytes = std::make_shared<std::array<std::byte, 1>>();
        (*bytes)[0] = std::byte{99};
        base::ConstBuffer buffer = *bytes;
        base::Datagram datagram{{&buffer, 1}, a};
        CHECK(io->SendBatch({&datagram, 1}, [bytes](auto) {}).ok());
        return true;
      }
    }
    if (wrong_token) {
      m->token.bytes[0] ^= std::byte{1};
    }
    auto bytes = std::make_shared<HandshakeBytes>(EncodeHandshakePacket(*m));
    base::ConstBuffer buffer = *bytes;
    base::Datagram packet{{&buffer, 1}, d.peer == a ? b : a};
    CHECK(io->SendBatch({&packet, 1}, [bytes](auto) {}).ok());
    return true;
  });
}

void Side::OpenAgent(base::Executor& e, Case mode, int n, Address server) {
  id.bytes[0] = std::byte(n);
  Config config;
  config.local_peer_id = id;
  config.local_ips = {Ip()};
  config.connect_timeout = base::TimeDelta::FromMilliseconds(1200);
  if (mode == Case::IPv6) {
    config.local_ips = {Ip("::1")};
  }
  if ((mode == Case::Fallback && n == 1) || mode == Case::DualStackRetry) {
    config.local_ips = {Ip("::1"), Ip()};
  }
  if (mode == Case::Cone || mode == Case::Reverse || mode == Case::Combined ||
      mode == Case::ConeWins) {
    config.enable_direct = mode != Case::Cone && mode != Case::Reverse;
    config.stun_servers = {server};
  }
  if (mode == Case::Timeout || mode == Case::OneWay ||
      mode == Case::WrongToken) {
    config.connect_timeout = base::TimeDelta::FromMilliseconds(350);
  }
  agent = Agent::Create(config, e);
}

void Side::Start(Side& other, Case mode, Relay* relay) {
  Callbacks cb;
  cb.allow_candidate = [&other](PeerId peer, Address a) {
    return peer == other.id && (a.host() == Ip() || a.host() == Ip("::1"));
  };
  cb.on_incoming = [this, mode](
                       PeerId,
                       const NegotiateTraversal&) -> std::optional<ChannelId> {
    ++authorized;
    if (mode == Case::Denied) {
      return {};
    }
    return ChannelId{72};
  };
  cb.on_state_changed = [this, mode](auto tx, TraversalState stage) {
    ++states;
    if (mode == Case::CancelPublish && stage == TraversalState::PathReady) {
      agent->Cancel(tx);
    }
  };
  cb.on_nat_changed = [this](const NatInfo& n) {
    CHECK(n.mapped);
    measured = true;
  };
  cb.on_failed = [this](TransactionId tx, FailureReason r) {
    CHECK(!finished.triggered());
    reason = r;
    terminal = tx;
    finished.trigger();
  };
  cb.on_traversal_succeeded = [this](TraversalResult r) {
    CHECK(!finished.triggered());
    CHECK(r.channel && r.socket_closed);
    CHECK(r.local_address == r.channel->local_address() &&
          r.remote_address == r.channel->remote_address());
    terminal = r.transaction_id;
    result = std::move(r);
    finished.trigger();
  };
  cb.send_traversal_message = [this, &other, mode, relay](PeerId dest,
                                                          TraversalMessage m) {
    CHECK(m.local_peer == id && dest == other.id && m.remote_peer == dest);
    // Drop the first offer entirely. The retry must retain both candidates
    // and both probe coroutines must drain before the selected channel exits.
    if (mode == Case::DualStackRetry &&
        std::holds_alternative<NegotiateTraversal>(m.payload)) {
      CHECK(std::get<NegotiateTraversal>(m.payload).candidates.size() == 2);
      if (++offers == 1) {
        return;
      }
    }
    // Simulate a lost listener reply and a lost completion. Neither may
    // cause a second allocation or make channel success depend on an RPC.
    if (mode == Case::Cone &&
        std::holds_alternative<ListenerSelected>(m.payload) &&
        ++listener_replies == 1) {
      return;
    }
    if (std::holds_alternative<PunchCompleted>(m.payload)) {
      return;
    }
    if (mode == Case::Combined && m.type == Operation::SelectPunchListener) {
      return;
    }
    if (mode == Case::Timeout) {
      return;
    }
    if (mode == Case::Signaling) {
      agent->NotifySendFailure(m.transaction_id);
      return;
    }
    if (relay) {
      if (auto* req = std::get_if<NegotiateTraversal>(&m.payload)) {
        relay->a = req->candidates[0].address;
        req->candidates[0].address = relay->io->local();
      }
      if (auto* response = std::get_if<TraversalNegotiated>(&m.payload)) {
        relay->b = response->listeners[0].address;
        response->listeners[0].address = relay->io->local();
      }
    }
    if (mode == Case::Reverse) {
      if (auto reply = std::get_if<TraversalNegotiated>(&m.payload)) {
        CHECK(reply->decision.active_peer == id);
        // Lose both replies to the duplicated first offer. The first
        // selection request will arrive before the initiator knows our role.
        if (++negotiations <= 2) {
          return;
        }
      }
      if (std::holds_alternative<SelectPunchListener>(m.payload)) {
        ++selections;
      }
    }
    if (force_new) {
      if (auto select = std::get_if<SelectPunchListener>(&m.payload)) {
        select->force_new = true;
      }
    }
    if (m.kind == MessageKind::Request) {
      if (!first) {
        first = m;
      }
      other.agent->HandleTraversalMessage({}, m);  // wrong authenticated peer
      other.agent->HandleTraversalMessage(id, m);  // duplicate delivery
    }
    if (auto* err = std::get_if<TraversalError>(&m.payload);
        err && err->reason == FailureReason::kUnsupported) {
      unsupported = true;
      return;
    }
    other.agent->HandleTraversalMessage(id, std::move(m));
  };
  agent->SetCallbacks(std::move(cb));
  CHECK(agent->Start().ok());
  CHECK(!agent->Start().ok());
}

coro::Task<void> Test(base::Executor& e, Case mode) {
  std::cout << "case " << int(mode) << std::endl;
  Side a, b;
  Relay relay;
  StunServer server;
  IO::Ptr stun;
  if (mode == Case::Cone || mode == Case::Combined || mode == Case::ConeWins) {
    stun = Open(e);
    CHECK(server.Start({stun}).ok());
  }
  if (mode == Case::ConeWins || mode == Case::LostConfirm ||
      mode == Case::OneWay || mode == Case::WrongToken) {
    relay.one_way = mode == Case::OneWay || mode == Case::ConeWins;
    relay.wrong_token = mode == Case::WrongToken;
    relay.Start(e);
  }
  a.OpenAgent(e, mode, 1, stun ? stun->local() : Address{});
  b.OpenAgent(e, mode, 2, stun ? stun->local() : Address{});
  a.Start(b, mode, relay.io ? &relay : nullptr);
  b.Start(a, mode, relay.io ? &relay : nullptr);
  if (stun) {
    CHECK(a.agent->DetectNat().ok());
  }
  ConnectOptions options;
  options.channel_id = {71};
  auto tx = a.agent->Connect(b.id, options);
  CHECK(tx.ok() && !a.agent->Connect(b.id).ok());
  TransactionId second;
  if (mode == Case::Simultaneous) {
    auto tx2 = b.agent->Connect(a.id);
    CHECK(tx2.ok());
    second = *tx2;
  }
  if (mode == Case::Cancel) {
    a.agent->Cancel(*tx);
  }
  if (mode == Case::Stop) {
    co_await a.agent->async_stop();
  }
  if (mode == Case::Direct) {
    TraversalMessage unsupported;
    unsupported.transaction_id = *tx;
    unsupported.session_token.bytes[0] = std::byte{1};
    unsupported.local_peer = a.id;
    unsupported.remote_peer = b.id;
    unsupported.request_id = 2;
    unsupported.type = Operation::SendPunchPacketEasySym;
    unsupported.payload = SendPunchPacketEasySym{};
    b.agent->HandleTraversalMessage(a.id, unsupported);
  }
  const auto deadline =
      base::Clock::Get()->Now() + base::TimeDelta::FromSeconds(2);
  if (mode == Case::LostConfirm) {
    co_await coro::anyOf(b.finished.get(), e.WaitUntil(deadline));
    CHECK(b.result && !a.finished.triggered());
    co_await b.agent->async_stop();
  }
  co_await coro::anyOf(a.finished.get(), e.WaitUntil(deadline));
  if (b.authorized && mode != Case::Denied) {
    co_await coro::anyOf(b.finished.get(), e.WaitUntil(deadline));
    CHECK(b.finished.triggered());
  }
  CHECK(a.finished.triggered() && a.terminal == *tx);
  if (mode == Case::Direct) {
    CHECK(b.unsupported);
  }
  if (mode == Case::Denied) {
    CHECK(a.reason == FailureReason::kUnauthorizedPeer && b.authorized == 1);
  } else if (mode == Case::Cancel || mode == Case::CancelPublish) {
    CHECK(a.reason == FailureReason::kCancelled);
  } else if (mode == Case::Stop) {
    CHECK(a.reason == FailureReason::kStopped);
  } else if (mode == Case::Signaling) {
    CHECK(a.reason == FailureReason::kSignalingFailed);
  } else if (mode == Case::Timeout || mode == Case::OneWay ||
             mode == Case::WrongToken) {
    CHECK(a.reason == FailureReason::kTimeout && !b.result);
  } else {
    CHECK(a.result && b.result && b.authorized == 1 &&
          a.result->channel->id().value == 71);
    if (mode == Case::Simultaneous) {
      CHECK(b.terminal == second);
    }
    if (mode == Case::Cone) {
      CHECK(a.result->connection_method == ConnectionMethod::ConeToCone &&
            a.measured && server.stats().binding_requests >= 3);
    }
    if (mode == Case::Cone) {
      CHECK(b.listener_replies >= 2);
    }
    if (mode == Case::Combined) {
      CHECK(a.result->connection_method == ConnectionMethod::Direct);
    }
    if (mode == Case::ConeWins) {
      CHECK(a.result->connection_method == ConnectionMethod::ConeToCone);
    }
    if (mode == Case::Fallback) {
      CHECK(a.result->local_address.host().IsIPv4());
    }
    if (mode == Case::DualStackRetry) {
      CHECK(a.offers >= 2 && a.states == 5 && b.states == 5);
      CHECK(a.result->local_address == b.result->remote_address);
      CHECK(b.result->local_address == a.result->remote_address);
    }
    if (mode == Case::IPv6) {
      CHECK(!a.result->local_address.host().IsIPv4());
    }
    CHECK(b.agent->GetStatistics().duplicate_requests >= 1);
    if (mode == Case::LostConfirm) {
      CHECK(relay.confirm >= 3 && relay.ack >= 2);
      int received = 0;
      CHECK(a.result->channel
                ->StartReceive(
                    [&](base::ReceiveBatch batch) {
                      for (auto& d : batch.packets()) {
                        CHECK(d.payload.size() == 1 &&
                              d.payload[0] == std::byte{99});
                        ++received;
                      }
                    },
                    [](auto) { CHECK(false); })
                .ok());
      CHECK(received == 1);
      a.result->channel->StopReceive();
    }
    a.agent->Cancel(*tx);
    if (a.first) {
      b.agent->HandleTraversalMessage(a.id, *a.first);
    }
    co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
    CHECK(a.agent->GetStatistics().succeeded == 1 &&
          b.agent->GetStatistics().succeeded == 1 && b.authorized == 1);
  }
  co_await a.agent->async_stop();
  co_await b.agent->async_stop();
  CHECK(!a.agent->Connect(b.id).ok() && !a.agent->GetStatistics().active);
  for (auto* side : {&a, &b}) {
    if (side->result) {
      co_await side->result->channel->async_close();
      co_await *side->result->socket_closed;
    }
  }
  server.Stop();
  for (auto* io : {&stun, &relay.io}) {
    if (*io) {
      auto closed = (*io)->closed_event();
      io->reset();
      co_await *closed;
    }
  }
}

// Hold two transactions and a diagnostic request in STUN gathering. Neither
// cancellation nor shutdown should have to wait for the silent server.
coro::Task<void> DrainDuringGather(base::Executor& e) {
  auto silent = Open(e);
  auto closed = silent->closed_event();
  Config config;
  config.local_peer_id.bytes[0] = std::byte{1};
  config.local_ips = {Ip()};
  config.enable_direct = false;
  config.stun_servers = {silent->local()};
  config.max_parallel_punches = 2;
  auto agent = Agent::Create(config, e);
  std::vector<TransactionId> cancelled, stopped;
  Callbacks cb;
  cb.allow_candidate = [](PeerId, Address) { return true; };
  // The collector can be in STUN while the connections await negotiation.
  cb.send_traversal_message = [](PeerId, TraversalMessage message) {
    CHECK(message.type == Operation::NegotiateTraversal);
  };
  cb.on_traversal_succeeded = [](TraversalResult) { CHECK(false); };
  cb.on_failed = [&](TransactionId id, FailureReason reason) {
    if (reason == FailureReason::kCancelled) {
      cancelled.push_back(id);
    } else {
      CHECK(reason == FailureReason::kStopped);
      stopped.push_back(id);
    }
  };
  agent->SetCallbacks(std::move(cb));
  CHECK(agent->Start().ok());
  CHECK(agent->DetectNat().ok());
  CHECK(agent->DetectNat().ok());
  PeerId peer;
  peer.bytes[0] = std::byte{2};
  auto first = agent->Connect(peer);
  peer.bytes[0] = std::byte{3};
  auto second = agent->Connect(peer);
  peer.bytes[0] = std::byte{4};
  CHECK(first.ok() && second.ok() && !agent->Connect(peer).ok());
  co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
  agent->Cancel(*first);
  co_await agent->async_stop();
  CHECK(agent->GetStatistics().active == 0);
  CHECK(cancelled.size() == 1 && cancelled.front() == *first);
  CHECK(stopped.size() == 1 && stopped.front() == *second);
  silent.reset();
  co_await *closed;
}

// A published socket can outlive its pool. The other socket must be fully
// closed before async_stop returns, even if the caller retains the winner.
coro::Task<void> ContextSockets(base::Executor& e) {
  TransactionId tx;
  tx.bytes[0] = std::byte{1};
  SocketPool pool(tx, 2);
  std::vector<SocketId> subscribed;
  Context core(
      e, pool, {}, std::make_shared<PendingBudget>(),
      base::Clock::Get()->Now() + base::TimeDelta::FromSeconds(3),
      [] { return true; }, [](Address) { return true; },
      [&](SocketId id) {
        CHECK(pool.Find(id));
        subscribed.push_back(id);
      },
      {});
  auto first = core.OpenSocket(Ip());
  CHECK(first.ok() && subscribed.size() == 1 && subscribed[0] == *first);
  auto borrowed = Open(e);
  auto closed = borrowed->closed_event();
  auto second = core.AttachSocket(borrowed);
  CHECK(second && subscribed.size() == 2 && subscribed[1] == second);
  CHECK(!core.AttachSocket(borrowed) && !core.OpenSocket(Ip()).ok());
  CHECK(subscribed.size() == 2);
  co_await pool.async_stop();
  borrowed.reset();
  co_await *closed;
}

coro::Task<void> PoolLifecycle(base::Executor& e) {
  TransactionId tx;
  tx.bytes[0] = std::byte{1};
  SocketPool pool(tx);
  auto budget = std::make_shared<PendingBudget>();
  auto first = pool.Open(e, Ip(), {}, budget);
  auto second = pool.Open(e, Ip(), {}, budget);
  CHECK(first.ok() && second.ok());
  auto winner = pool.Find(*first);
  auto closed = winner->closed_event();
  auto other_closed = pool.Find(*second)->closed_event();
  const std::array payload{std::byte{42}};
  const auto to = winner->local();
  auto wrong_tx =
      co_await pool.async_send(TransactionId{}, *second, to, payload);
  auto wrong_socket = co_await pool.async_send(tx, SocketId{}, to, payload);
  CHECK(!wrong_tx.ok() && !wrong_socket.ok());
  auto sent = co_await pool.async_send(tx, *second, to, payload);
  CHECK(sent.ok());
  co_await pool.async_stop(*first);
  CHECK(other_closed->triggered() && !closed->triggered());
  CHECK(!pool.Find(*first) && !pool.Find(*second));
  auto stopped = co_await pool.async_send(tx, *first, to, payload);
  CHECK(!stopped.ok());
  winner.reset();
  co_await *closed;
}

// Keep the first channel alive while connecting another peer through the
// same server port. The first replay handler must not consume the new probe.
coro::Task<void> SharedListener(base::Executor& e) {
  auto stun = Open(e);
  StunServer server;
  CHECK(server.Start({stun}).ok());
  Side hub;
  hub.OpenAgent(e, Case::Cone, 1, stun->local());
  Side clients[4];
  Side paused;
  paused.OpenAgent(e, Case::Cone, 6, stun->local());
  paused.Start(hub, Case::Cone, nullptr);
  TransactionId paused_id;
  Address paused_address;
  coro::Event borrowed, cancelled;
  bool cancelling = false;
  coro::Event delivered[4];
  std::vector<TraversalResult> accepted;
  Callbacks cb;
  cb.on_failed = [&](auto tx, auto reason) {
    if (tx == paused_id && reason == FailureReason::kCancelled) {
      cancelled.trigger();
      return;
    }
    std::cerr << "hub failed after " << accepted.size()
              << " peers, reason=" << int(reason) << std::endl;
    CHECK(false);
  };
  cb.on_incoming = [](auto, const auto&) {
    return std::optional<ChannelId>{ChannelId{}};
  };
  cb.allow_candidate = [](PeerId, Address address) {
    return address.host() == Ip();
  };
  cb.send_traversal_message = [&](PeerId peer, TraversalMessage message) {
    if (peer == paused.id) {
      if (auto selected = std::get_if<ListenerSelected>(&message.payload)) {
        // Drop all listener replies so this transaction holds a reference
        // without ever authorizing a batch.
        paused_address = selected->listener.address;
        if (!borrowed.triggered()) {
          borrowed.trigger();
        }
        return;
      }
      paused.agent->HandleTraversalMessage(hub.id, std::move(message));
      return;
    }
    if (peer == clients[1].id && !cancelling &&
        std::holds_alternative<ListenerSelected>(message.payload)) {
      CHECK(std::get<ListenerSelected>(message.payload).listener.address ==
            paused_address);
      cancelling = true;
      hub.agent->Cancel(paused_id);
      paused.agent->Cancel(paused_id);
    }
    for (auto& client : clients) {
      if (client.id == peer) {
        client.agent->HandleTraversalMessage(hub.id, std::move(message));
        return;
      }
    }
    CHECK(false);
  };
  cb.on_traversal_succeeded = [&](TraversalResult result) {
    accepted.push_back(std::move(result));
    delivered[accepted.size() - 1].trigger();
  };
  hub.agent->SetCallbacks(std::move(cb));
  CHECK(hub.agent->Start().ok());
  for (int i = 0; i < 4; ++i) {
    auto& client = clients[i];
    client.OpenAgent(e, Case::Cone, i + 2, stun->local());
    client.force_new = i == 2;
    client.Start(hub, Case::Cone, nullptr);
    if (i == 1) {
      auto tx = paused.agent->Connect(hub.id);
      CHECK(tx.ok());
      paused_id = *tx;
      co_await coro::anyOf(borrowed.get(),
                           e.WaitFor(base::TimeDelta::FromSeconds(2)));
      CHECK(borrowed.triggered());
    }
    if (i == 3) {
      hub.agent->NotifyNetworkChanged({});
    }
    CHECK(client.agent->Connect(hub.id).ok());
    co_await coro::anyOf(client.finished.get(),
                         e.WaitFor(base::TimeDelta::FromSeconds(2)));
    if (!client.result) {
      std::cerr << "client " << i << " failed, reason=" << int(client.reason)
                << std::endl;
    }
    CHECK(client.result &&
          client.result->connection_method == ConnectionMethod::ConeToCone);
    // Receiving ConfirmAck can precede the sender's completion notification.
    // Wait for both ends to publish before changing the server network.
    co_await coro::anyOf(delivered[i].get(),
                         e.WaitFor(base::TimeDelta::FromSeconds(2)));
    CHECK(delivered[i].triggered());
    if (i == 1) {
      co_await cancelled;
      co_await paused.finished;
      CHECK(paused.reason == FailureReason::kCancelled);
      co_await paused.agent->async_stop();
    }
    co_await client.agent->async_stop();
  }
  CHECK(accepted.size() == 4);
  CHECK(accepted[0].local_address == accepted[1].local_address);
  CHECK(accepted[0].local_address != accepted[2].local_address);
  CHECK(accepted[0].local_address != accepted[3].local_address);
  CHECK(accepted[2].local_address != accepted[3].local_address);
  co_await hub.agent->async_stop();
  hub.agent.reset();
  for (auto& client : clients) {
    co_await client.result->channel->async_close();
    co_await *client.result->socket_closed;
  }
  // A shared close event can only fire after the final route is gone.
  for (auto& result : accepted) {
    co_await result.channel->async_close();
  }
  for (auto& result : accepted) {
    co_await *result.socket_closed;
  }
  server.Stop();
  auto closed = stun->closed_event();
  stun.reset();
  co_await *closed;
}

// A four-address local STUN service gives A an OpenInternet snapshot.
// The single-address service leaves B Unknown. Only A calls Connect, but
// B must request the listener from A. Both ends still use A's wire ID.
coro::Task<void> ReverseCone(base::Executor& e) {
  std::vector<IO::Ptr> sockets{Open(e), Open(e)};
  for (int i = 0; i < 2; ++i) {
    auto socket = IO::Open(e, {Ip("127.0.0.2"), sockets[i]->local().port()}, {},
                           std::make_shared<PendingBudget>());
    CHECK(socket.ok());
    sockets.push_back(std::move(*socket));
  }
  StunServer full, single;
  CHECK(full.Start(sockets).ok());
  sockets.push_back(Open(e));
  CHECK(single.Start({sockets.back()}).ok());
  Side a, b;
  a.OpenAgent(e, Case::Reverse, 1, sockets.front()->local());
  b.OpenAgent(e, Case::Reverse, 2, sockets.back()->local());
  a.Start(b, Case::Reverse, nullptr);
  b.Start(a, Case::Reverse, nullptr);
  for (int i = 0; i < 100 && !a.measured; ++i) {
    co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
  }
  CHECK(a.agent->GetNatInfo().nat_type() == NatType::OpenInternet);
  auto tx = a.agent->Connect(b.id);
  CHECK(tx.ok());
  co_await a.finished;
  co_await b.finished;
  CHECK(a.result && b.result && a.terminal == *tx && b.terminal == *tx);
  CHECK(b.negotiations > 2 && b.selections >= 2 && a.selections == 0);
  CHECK(b.authorized == 1 && a.authorized == 0);
  co_await a.agent->async_stop();
  co_await b.agent->async_stop();
  for (auto* side : {&a, &b}) {
    co_await side->result->channel->async_close();
    co_await *side->result->socket_closed;
  }
  full.Stop();
  single.Stop();
  for (auto& socket : sockets) {
    auto closed = socket->closed_event();
    socket.reset();
    co_await *closed;
  }
}

coro::Task<void> RequestBoundaries(base::Executor& e) {
  using base::TimeDelta;
  auto now = base::Clock::Get()->Now();
  PunchListener listener;
  listener.io = Open(e);
  listener.selected = listener.activity = now;
  CHECK(!listener.Reusable(Ip(), now));
  listener.state = PunchListener::State::Active;
  CHECK(listener.Reusable(Ip(), now + TimeDelta::FromSeconds(39)));
  CHECK(!listener.Reusable(Ip(), now + TimeDelta::FromSeconds(40)));
  listener.selected = now + TimeDelta::FromSeconds(20);
  CHECK(listener.Reusable(Ip(), now + TimeDelta::FromSeconds(49)));
  CHECK(!listener.Reusable(Ip(), now + TimeDelta::FromSeconds(50)));
  listener.mapping_expires = now + TimeDelta::FromSeconds(2);
  CHECK(listener.Reusable(Ip(), now));
  CHECK(!listener.Reusable(Ip(), *listener.mapping_expires));
  listener.state = PunchListener::State::Retiring;
  CHECK(!listener.Reusable(Ip(), now));
  auto closed = listener.io->closed_event();
  listener.io.reset();
  co_await *closed;

  // A synchronous signaling adapter may return before async_request first
  // suspends. Wrong identities must leave the correct waiter intact.
  PeerId local, peer;
  local.bytes[0] = std::byte{1};
  peer.bytes[0] = std::byte{2};
  auto wire = GenerateTransactionId();
  CHECK(wire.ok());
  SessionToken token;
  token.bytes[0] = std::byte{1};
  PunchSignaling signaling;
  TraversalMessage late;
  unsigned calls = 0;
  signaling.Bind(local, peer, *wire, token, [&](TraversalMessage request) {
    ++calls;
    late =
        PunchSignaling::Response(request, TraversalError{FailureReason::kBusy});
    auto wrong = late;
    wrong.session_token = {};
    CHECK(!signaling.Deliver(wrong));
    wrong = late;
    ++wrong.request_id;
    CHECK(!signaling.Deliver(wrong));
    wrong = late;
    wrong.local_peer = local;
    CHECK(!signaling.Deliver(wrong));
    CHECK(signaling.Deliver(late));
    CHECK(!signaling.Deliver(late));
  });
  SocketPool pool(*wire);
  std::vector<Address> servers;
  Context core(
      e, pool, {}, std::make_shared<PendingBudget>(),
      now + TimeDelta::FromSeconds(3), [] { return true; },
      [](Address) { return true; }, {}, {});
  PunchContext context(core, signaling, Ip(), servers, {}, NatType::Unknown,
                       NatType::Unknown, {});
  PunchListenerPool listeners;
  SymPunchLock lock;
  PunchConnector connector(local, listeners, lock);
  auto held = lock.TryLock();
  CHECK(held && !lock.TryLock());
  // A pending symmetric attempt must be cancelled without sending an RPC.
  co_await coro::anyOf(
      connector.Connect(context, {PunchMethod::SymToCone, local}),
      e.WaitFor(TimeDelta::FromMilliseconds(10)));
  CHECK(!calls && !lock.TryLock());
  // Cancel during the first 100 ms backoff. No retry may survive this group.
  co_await coro::anyOf(
      connector.Connect(context, {PunchMethod::ConeToCone, local}),
      e.WaitFor(TimeDelta::FromMilliseconds(20)));
  CHECK(calls == 1 && !signaling.Deliver(late));
  held.reset();
  CHECK(lock.TryLock());
  {
    PunchConnector passive(local, listeners, lock);
    PunchSignaling inbound;
    unsigned busy = 0;
    inbound.Bind(local, peer, *wire, token, [&](TraversalMessage reply) {
      CHECK(std::get<TraversalError>(reply.payload).reason ==
            FailureReason::kBusy);
      ++busy;
    });
    PunchDecision decision{PunchMethod::SymToCone, peer};
    TraversalMessage request{*wire,
                             2,
                             token,
                             Operation::SelectPunchListener,
                             MessageKind::Request,
                             peer,
                             local,
                             SelectPunchListener{10, true}};
    auto occupied = lock.TryLock();
    CHECK(!passive.HandleMessage(inbound, decision, request) && busy == 1);
    occupied.reset();
    ++request.request_id;
    request.payload = SelectPunchListener{12, true};
    CHECK(!passive.HandleMessage(inbound, decision, request));
    CHECK(passive.HandleMessage(inbound, decision, request));
    CHECK(busy == 1 && !lock.TryLock());
  }
  CHECK(lock.TryLock());
  // An existing mapping can satisfy a listener without STUN.
  context.mapping = [](Address bound) {
    return PortMapping{bound,
                       base::Clock::Get()->Now() + TimeDelta::FromSeconds(5)};
  };
  std::shared_ptr<PunchListener> mapped;
  auto acquired = co_await listeners.Acquire(context, false, true, mapped);
  CHECK(acquired == FailureReason::kNone && mapped->mapping_expires &&
        mapped->mapped == mapped->io->local());
  listeners.Detach(mapped);
  auto mapped_closed = mapped->io->closed_event();
  mapped.reset();
  co_await *mapped_closed;
  signaling.Bind(local, peer, *wire, token, [&](TraversalMessage request) {
    late = PunchSignaling::Response(request, ListenerSelected{});
  });
  auto timeout = co_await signaling.async_request(
      e, Operation::SelectPunchListener, SelectPunchListener{2},
      base::Clock::Get()->Now() + TimeDelta::FromMilliseconds(20));
  CHECK(std::get<TraversalError>(timeout).reason == FailureReason::kTimeout);
  CHECK(!signaling.Deliver(late));
  co_await pool.async_stop();
}

coro::Task<void> SharedCollector(base::Executor& e) {
  auto socket = Open(e);
  StunServer server;
  CHECK(server.Start({socket}).ok());
  auto invalid = NatCollector::Create({}, e);
  CHECK(!invalid->Start().ok());
  co_await invalid->async_stop();
  NatCollectorConfig nat;
  nat.local_ips = {Ip()};
  nat.stun_servers = {socket->local()};
  auto collector = NatCollector::Create(nat, e);
  int updates = 0;
  CHECK(collector->Start([&](const NatInfo&) { ++updates; }).ok());
  CHECK(!collector->Start().ok());
  for (int i = 0; i < 200 && !updates; ++i) {
    co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
  }
  CHECK(updates == 1 && collector->Snapshot().mapped);

  Config config;
  config.local_ips = nat.local_ips;
  config.local_peer_id.bytes[0] = std::byte{1};
  config.enable_cone = false;
  auto first = Agent::Create(config, e, collector);
  config.local_peer_id.bytes[0] = std::byte{2};
  auto second = Agent::Create(config, e, collector);
  for (auto* agent : {first.get(), second.get()}) {
    Callbacks cb;
    cb.allow_candidate = [](PeerId, Address) { return true; };
    cb.on_failed = [](TransactionId, FailureReason) { CHECK(false); };
    cb.on_traversal_succeeded = [](TraversalResult) { CHECK(false); };
    agent->SetCallbacks(std::move(cb));
    agent->signalling().SetSender([](PeerId, TraversalMessage) {});
    CHECK(agent->Start().ok());
    CHECK(agent->GetNatInfo().mapped == collector->Snapshot().mapped);
  }
  co_await first->async_stop();
  CHECK(second->DetectNat().ok());
  second->NotifyNetworkChanged(NetworkId{2});
  CHECK(!second->GetNatInfo().mapped);
  for (int i = 0; i < 200 && updates < 2; ++i) {
    co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
  }
  CHECK(updates == 2 && second->GetNatInfo().mapped);
  co_await second->async_stop();
  CHECK(collector->Compatible(e, NetworkId{2}, Ip()));
  co_await collector->async_stop();
  CHECK(!collector->Compatible(e, NetworkId{2}, Ip()));
  server.Stop();
  auto closed = socket->closed_event();
  socket.reset();
  co_await *closed;
}

// Simulate directional mappings with loopback STUN. During collection the two
// targets and extra socket produce consecutive ports. During traversal the
// advertised port differs by one from the actual UDP listener.
coro::Task<void> PredictedPaths(base::Executor& e,
                                bool both,
                                bool cone_first,
                                bool drop_cone = true,
                                bool irregular = false,
                                bool multi = false) {
  std::vector<IO::Ptr> servers;
  std::vector<IO::Subscription> handlers;
  Config configs[2];
  std::unique_ptr<Agent> agents[2];
  std::optional<TraversalResult> results[2];
  bool collecting = true;
  bool saw_cone = false, saw_special = false;
  unsigned expired_lookups = 0;
  unsigned round = 0;
  for (int i = 0; i < 2; ++i) {
    auto& c = configs[i];
    c.local_peer_id.bytes[0] = std::byte(i + 1);
    c.local_ips = {Ip()};
    c.enable_direct = false;
    c.try_cone_before_sym = cone_first;
    c.supports_multi_round = [multi](PeerId) { return multi; };
    if (cone_first) {
      c.lookup_port_mapping = [&](Address bound) {
        ++expired_lookups;
        // Never use the expired mapping, even though its address is valid.
        return PortMapping{Address(bound.host(), 1), base::Timestamp::Zero()};
      };
    }
    c.connect_timeout = base::TimeDelta::FromMilliseconds(2400);
    int step = i == 0 ? 1 : both ? -1 : 0;
    auto count = std::make_shared<int>(0);
    for (int j = 0; j < 2; ++j) {
      auto io = Open(e);
      servers.push_back(io);
      c.stun_servers.push_back(io->local());
      handlers.push_back(io->RegisterPacketHandler(
          100, [&, step, count, raw = io.get()](const auto& d) {
            auto msg = Decode(d.payload);
            CHECK(msg && msg->type == MessageType::BindingRequest);
            msg->type = MessageType::BindingSuccess;
            int port = collecting
                           ? 30000 + step * (*count)++ * (irregular ? 200 : 1)
                           : int(d.peer.port()) - step;
            // The first two mappings cannot connect. Only the third pair
            // reaches the real loopback endpoints.
            if (multi && !collecting && round < 3) {
              port = 20000 + step;
            }
            if (port > 65535) {
              port = int(d.peer.port());
            }
            CHECK(port > 0 && port <= 65535);
            msg->mapped = Address(d.peer.host(), static_cast<uint16_t>(port));
            auto bytes = std::make_shared<std::vector<std::byte>>(Encode(*msg));
            base::ConstBuffer view = *bytes;
            base::Datagram packet{{&view, 1}, d.peer};
            CHECK(raw->SendBatch({&packet, 1},
                                 [bytes](auto r) { CHECK(r.status.ok()); })
                      .ok());
            return true;
          }));
    }
    agents[i] = Agent::Create(c, e);
    Callbacks cb;
    cb.on_incoming = [](PeerId, const NegotiateTraversal&) {
      return std::optional<ChannelId>(ChannelId{});
    };
    cb.allow_candidate = [](PeerId, Address addr) {
      return addr.host() == Ip();
    };
    cb.on_failed = [](TransactionId, FailureReason reason) {
      std::cerr << "predicted path failed " << int(reason) << std::endl;
      CHECK(false);
    };
    cb.on_traversal_succeeded = [&, i](TraversalResult r) {
      CHECK(!results[i]);
      results[i] = std::move(r);
    };
    agents[i]->SetCallbacks(std::move(cb));
    agents[i]->signalling().SetFrameSender(
        [&, i](PeerId peer, SendId id, SignalFrame frame) {
          CHECK(peer == configs[1 - i].local_peer_id);
          auto msg = DecodeSignal(frame);
          CHECK(msg);
          if (auto select = std::get_if<SelectPunchListener>(&msg->payload)) {
            round = rounds::Index(select->pair_id);
          }
          if (id.operation == Operation::SendPunchPacketCone) {
            saw_cone = true;
            if (drop_cone) {
              return true;  // First listener is already attached. Lose the
                            // reverse RPC.
            }
          }
          if (id.operation == (both ? Operation::SendPunchPacketBothEasySym
                                    : Operation::SendPunchPacketEasySym)) {
            saw_special = true;
          }
          auto& remote = agents[1 - i]->signalling();
          CHECK(!remote.ReceiveFrame(peer, frame));
          CHECK(remote.ReceiveFrame(configs[i].local_peer_id, frame));
          if (id.kind == MessageKind::Request) {
            CHECK(remote.ReceiveFrame(configs[i].local_peer_id, frame));
          }
          return true;
        });
    CHECK(agents[i]->Start().ok());
  }
  for (int n = 0; n < 200 && (!agents[0]->GetNatInfo().mapped ||
                              !agents[1]->GetNatInfo().mapped);
       ++n) {
    co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
  }
  CHECK(agents[0]->GetNatInfo().nat_type() ==
        (irregular ? NatType::Symmetric : NatType::SymmetricEasyInc));
  if (both) {
    CHECK(agents[1]->GetNatInfo().nat_type() == NatType::SymmetricEasyDec);
  }
  collecting = false;
  CHECK(agents[1]->Connect(configs[0].local_peer_id).ok());
  for (int n = 0; n < 300 && (!results[0] || !results[1]); ++n) {
    co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
  }
  CHECK(saw_special == (!cone_first || drop_cone) && saw_cone == cone_first);
  if (cone_first) {
    CHECK(expired_lookups >= 2);
  }
  CHECK(round == (multi ? 3u : saw_special ? 1u : 0u));
  auto expected = !saw_special ? ConnectionMethod::ConeToCone
                  : both       ? ConnectionMethod::EasySymToEasySym
                               : ConnectionMethod::SymToCone;
  for (auto& r : results) {
    CHECK(r && r->connection_method == expected);
  }
  CHECK(results[0]->local_address == results[1]->remote_address);
  CHECK(results[1]->local_address == results[0]->remote_address);
  for (auto& agent : agents) {
    co_await agent->async_stop();
  }
  // The confirmed channel must retain the winning socket after both agents
  // and all losing candidates have drained.
  for (int i = 0; i < 2; ++i) {
    auto& from = *results[i]->channel;
    auto& to = *results[1 - i]->channel;
    bool received = false;
    std::byte value{0x42};
    CHECK(to.StartReceive(
                [&](base::ReceiveBatch batch) {
                  for (auto& d : batch.packets()) {
                    CHECK(d.payload.size() == 1 && d.payload.front() == value);
                    received = true;
                  }
                },
                [](auto) { CHECK(false); })
              .ok());
    base::ConstBuffer view{&value, 1};
    base::Datagram packet{{&view, 1}, from.remote_address()};
    auto sent = co_await from.async_send_batch({&packet, 1});
    CHECK(sent.status.ok());
    for (int n = 0; n < 100 && !received; ++n) {
      co_await e.WaitFor(base::TimeDelta::FromMilliseconds(5));
    }
    to.StopReceive();
    CHECK(received);
  }
  for (auto& r : results) {
    co_await r->channel->async_close();
  }
  for (auto& r : results) {
    co_await *r->socket_closed;
  }
  handlers.clear();
  for (auto& io : servers) {
    auto closed = io->closed_event();
    io.reset();
    co_await *closed;
  }
}

coro::Task<void> FrameFailure(base::Executor& e) {
  Config c;
  c.local_peer_id.bytes[0] = std::byte{1};
  c.local_ips = {Ip()};
  PeerId peer;
  peer.bytes[0] = std::byte{2};
  auto agent = Agent::Create(c, e);
  int failures = 0;
  Callbacks cb;
  cb.on_failed = [&](TransactionId, FailureReason reason) {
    CHECK(reason == FailureReason::kSignalingFailed);
    ++failures;
  };
  cb.allow_candidate = [](PeerId, Address) { return true; };
  cb.on_traversal_succeeded = [](TraversalResult) { CHECK(false); };
  agent->SetCallbacks(std::move(cb));
  std::optional<SendId> last;
  agent->signalling().SetFrameSender([&](PeerId, SendId id, SignalFrame) {
    last = id;
    return failures != 0;
  });
  CHECK(agent->Start().ok());
  auto first = agent->Connect(peer);
  CHECK(first.ok());
  for (int n = 0; n < 100 && !failures; ++n) {
    co_await e.WaitFor(base::TimeDelta::FromMilliseconds(5));
  }
  CHECK(failures == 1 && last);
  auto stale = *last;
  last.reset();
  auto second = agent->Connect(peer);
  CHECK(second.ok());
  for (int n = 0; n < 100 && !last; ++n) {
    co_await e.WaitFor(base::TimeDelta::FromMilliseconds(5));
  }
  CHECK(last);
  agent->signalling().NotifySendFailure(stale);
  auto wrong = *last;
  ++wrong.request;
  agent->signalling().NotifySendFailure(wrong);
  co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
  CHECK(failures == 1 && agent->GetStatistics().active == 1);
  agent->signalling().NotifySendFailure(*last);
  for (int n = 0; n < 100 && failures < 2; ++n) {
    co_await e.WaitFor(base::TimeDelta::FromMilliseconds(5));
  }
  CHECK(failures == 2);
  co_await agent->async_stop();
}

coro::Task<void> Run(base::Executor& e) {
  co_await FrameFailure(e);
  co_await PredictedPaths(e, false, false);
  co_await PredictedPaths(e, false, false, true, true);
  co_await PredictedPaths(e, false, true, false);
  co_await PredictedPaths(e, false, true);
  co_await PredictedPaths(e, true, true);
  co_await PredictedPaths(e, true, false, false, false, true);
  co_await PredictedPaths(e, false, false, false, false, true);
  co_await SharedCollector(e);
  co_await RequestBoundaries(e);
  co_await ReverseCone(e);
  co_await SharedListener(e);
  co_await ContextSockets(e);
  co_await PoolLifecycle(e);
  co_await DrainDuringGather(e);
  for (auto mode :
       {Case::Direct, Case::Simultaneous, Case::Cone, Case::Combined,
        Case::ConeWins, Case::IPv6, Case::Fallback, Case::DualStackRetry,
        Case::Denied, Case::Cancel, Case::Timeout, Case::Signaling,
        Case::LostConfirm, Case::OneWay, Case::WrongToken, Case::Stop,
        Case::CancelPublish}) {
    co_await Test(e, mode);
  }
  e.Stop();
}

}  // namespace m3

int main() {
  m3::Policy();
  m3::Codec();
  base::Executor e;
  e.Run([&] { return m3::Run(e); });
}
