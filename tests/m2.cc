#include <cstdlib>
#include <iostream>
#include <utility>

#include "base/coroutine/coroutine.h"
#include "p2p/core/transport_channel.h"
#include "p2p/nat/nat_detector.h"
#include "p2p/stun/codec_internal.h"
#include "p2p/stun/stun_server.h"

#define CHECK(x)                                              \
  do {                                                        \
    if (!(x)) {                                               \
      std::cerr << __LINE__ << " failed " << #x << std::endl; \
      std::abort();                                           \
    }                                                         \
  } while (false)
using namespace p2p;
namespace coro = base::coro;
using P = PortAllocation;
using IO = SharedUdpSocket;
using Task = coro::Task<void>;
Address Addr(const char* ip, uint16_t port) {
  base::IpAddress host;
  CHECK(host.FromString(ip));
  return {host, port};
}

void Codec() {
  // Independent IEEE CRC-32 fixture for an empty request with a zero ID.
  Message fp;
  fp.fingerprint = true;
  auto encoded = Encode(fp);
  CHECK(encoded.size() == 28 && encoded[24] == std::byte{0xb2} &&
        encoded[25] == std::byte{0xaa} && encoded[26] == std::byte{0xf9} &&
        encoded[27] == std::byte{0xf6} && Decode(encoded)->fingerprint);
  encoded.back() ^= std::byte{1};
  CHECK(!Decode(encoded));
  encoded.back() ^= std::byte{1};
  encoded.resize(32);
  encoded[3] = std::byte{12};
  CHECK(!Decode(encoded));
  fp.software = "libp2p-test";
  CHECK(Decode(Encode(fp))->software == fp.software);
  // RFC 5769 section 2.2 XOR-MAPPED-ADDRESS, without optional attributes.
  unsigned char wire[] = {1,    1,    0,    12,   0x21, 0x12, 0xa4, 0x42,
                          0xb7, 0xe7, 0xa7, 1,    0xbc, 0x34, 0xd6, 0x86,
                          0xfa, 0x87, 0xdf, 0xae, 0,    32,   0,    8,
                          0,    1,    0xa1, 0x47, 0xe1, 0x12, 0xa6, 0x43};
  auto b = std::as_bytes(std::span(wire));
  auto m = Decode(b);
  CHECK(m && m->mapped == Addr("192.0.2.1", 32853));
  auto bytes = Encode(*m);
  CHECK(std::equal(bytes.begin(), bytes.end(), b.begin(), b.end()));
  for (size_t i = 0; i < b.size(); i++) {
    CHECK(!Decode(b.first(i)));
  }
  for (auto i : {0, 2, 4, 22, 25}) {
    auto bad = bytes;
    bad[i] ^= std::byte{4};
    CHECK(!Decode(bad));
  }
  m->mapped = Addr("2001:db8::1", 65535);
  CHECK(Decode(Encode(*m))->mapped == m->mapped);
  m->include_mapped = true;
  auto dual = Encode(*m);
  CHECK(dual.size() == 68 && dual[21] == std::byte{1} &&
        dual[45] == std::byte{32} && Decode(dual)->mapped == m->mapped);
  for (auto code : {ErrorCode::BadRequest, ErrorCode::UnknownAttribute,
                    ErrorCode::ServerError}) {
    Message err;
    err.type = MessageType::BindingError;
    err.error = BindingError{code, "error", {}};
    if (code == ErrorCode::UnknownAttribute) {
      err.error->unknown_attributes = {3};
    }
    auto decoded = Decode(Encode(err));
    CHECK(decoded && decoded->error && decoded->error->code == code &&
          decoded->error->reason == "error" && !decoded->mapped &&
          decoded->error->unknown_attributes == err.error->unknown_attributes);
  }
  // An absent CHANGE-REQUEST and an explicit zero have different semantics.
  Message request;
  CHECK(Encode(request).size() == 20);
  request.has_change = true;
  for (auto [change, wire_value] :
       {std::pair{ChangeRequest::None, 0x00},
        std::pair{ChangeRequest::Port, 0x02},
        std::pair{ChangeRequest::Ip, 0x04},
        std::pair{ChangeRequest::IpAndPort, 0x06}}) {
    request.change = change;
    auto packet = Encode(request);
    CHECK(packet.size() == 28 && packet[27] == std::byte(wire_value));
    auto decoded = Decode(packet);
    CHECK(decoded && decoded->has_change && decoded->change == change);
  }
  request.has_change = false;
  request.change = ChangeRequest::IpAndPort;
  auto raw = Encode(request);
  std::optional<BindingError> issue;
  raw[21] = std::byte{0x55};
  CHECK(detail::DecodeRequest(raw, issue) && issue &&
        issue->code == ErrorCode::UnknownAttribute &&
        issue->unknown_attributes.front() == 0x55);
  raw[21] = std::byte{3};
  raw[27] = std::byte{1};
  CHECK(detail::DecodeRequest(raw, issue) && issue &&
        issue->code == ErrorCode::BadRequest);
}

// A mapping table keyed by destination, plus a filter over contacted peers.
struct Model {
  int mapping;
  int filter;
  int step;
  bool expire = false;
  bool loss = false;
  std::vector<Address> peers;
  Address a = Addr("192.0.2.1", 3478);
  Address other = Addr("192.0.2.2", 3479);
  coro::Task<Reply> operator()(Address target,
                               ChangeRequest change,
                               Address source) {
    if (change != ChangeRequest::None) {
      CHECK(peers.size() == 1 && target == a);
    }
    if (loss && target != a) {
      co_return Reply{{}, {}, true};
    }
    auto matches = [](Address x, Address y, int mode) {
      return mode == 1 || (mode == 2 ? x.host() == y.host() : x == y);
    };
    auto it = std::find_if(peers.begin(), peers.end(), [&](Address p) {
      return matches(p, target, mapping);
    });
    auto index = it - peers.begin();
    if (it == peers.end()) {
      peers.push_back(target);
    }
    if (!matches(target, source, filter)) {
      co_return Reply{{}, {}, true};
    }
    Message m;
    m.type = MessageType::BindingSuccess;
    m.other = other;
    m.mapped = Addr("203.0.113.2",
                    40000 + index * step +
                        (expire && target == a && peers.size() > 1 ? 100 : 0));
    co_return Reply{m, Addr("10.0.0.1", 5000)};
  }
};

Task Models() {
  for (int m = 1; m <= 3; m++) {
    for (int f = 1; f <= 3; f++) {
      for (int step : {-1, 1, 4}) {
        Model model{m, f, step};
        auto n = co_await Measure(model.a, std::ref(model), {1});
        CHECK(n.mapping == MappingBehavior(m) &&
              n.filtering == FilteringBehavior(f));
        CHECK(n.filtering_confidence == FilteringConfidence::SingleSource);
        if (m == 1) {
          CHECK(n.nat_type() == (f == 1   ? NatType::FullCone
                                 : f == 2 ? NatType::Restricted
                                          : NatType::PortRestricted));
        }
        if (m == 3) {
          CHECK(n.allocation.stride == step);
        }
      }
    }
  }
  for (bool loss : {true, false}) {
    Model model{3, 3, 1, !loss, loss};
    auto n = co_await Measure(model.a, std::ref(model), {});
    CHECK(n.mapping == MappingBehavior::Unknown);
    if (!loss) {
      CHECK(!n.mapped);
    }
  }
  std::vector<Address> samples;
  for (int p : {8100, 42000, 7000, 12100, 25112, 8069, 50123, 32100}) {
    samples.push_back(Addr("203.0.113.1", p));
  }
  CHECK(Analyze(4000, samples).kind == P::Random);
  NatInfo random_nat;
  random_nat.mapping = MappingBehavior::AddressPortDependent;
  random_nat.allocation = Analyze(4000, samples);
  CHECK(random_nat.nat_type() == NatType::Symmetric);
  CHECK(std::string(random_nat.Type()) == "Symmetric");
  NatInfo cone;
  cone.local = Addr("10.0.0.1", 5000);
  cone.mapped = cone.local;
  cone.mapping = MappingBehavior::EndpointIndependent;
  cone.filtering = FilteringBehavior::EndpointIndependent;
  CHECK(cone.nat_type() == NatType::OpenInternet);
  cone.mapped = Addr("203.0.113.1", 5000);
  CHECK(cone.nat_type() == NatType::NoPat);
  CHECK(std::string(cone.Type()) == "NoPat");
  cone.mapped = Addr("203.0.113.1", 5001);
  CHECK(cone.nat_type() == NatType::FullCone);
  cone.filtering = FilteringBehavior::AddressDependent;
  CHECK(std::string(cone.Type()) == "Restricted");
  cone.filtering = FilteringBehavior::AddressPortDependent;
  CHECK(std::string(cone.Type()) == "PortRestricted");
  samples.back() = Addr("203.0.113.2", 32100);
  CHECK(Analyze(4000, samples).kind == P::Unknown);
}

IO::Ptr Open(base::Executor& e, std::shared_ptr<PendingBudget> budget) {
  auto s = IO::Open(e, Addr("127.0.0.1", 0), {}, budget);
  CHECK(s.ok());
  return *s;
}

Task NatDetectionModels() {
  Address a = Addr("192.0.2.1", 3478), b = Addr("192.0.2.2", 3478),
          c = Addr("192.0.2.3", 3478);
  auto response = [](int port, int local = 5000) {
    Message m;
    m.type = MessageType::BindingSuccess;
    m.mapped = Addr("203.0.113.1", port);
    return Reply{m, Addr("10.0.0.1", local)};
  };
  for (int delta : {0, 1, -1, 30}) {
    std::vector<Address> targets{a, a, b, c};
    Probe ask = [&](Address t, ChangeRequest change,
                    Address from) -> coro::Task<Reply> {
      CHECK(change == ChangeRequest::None && t == from);
      if (t == c) {
        co_return Reply{{}, {}, true};
      }
      co_return response(t == a ? 40000 : 40000 + delta);
    };
    auto result = co_await ProbeNatBehavior(targets, ask, {7});
    CHECK(result.probe_results.size() == 3 && result.valid_target_count == 2 &&
          result.distinct_source_count == 2);
    CHECK(result.nat_info.network.value == 7 &&
          result.nat_info.filtering == FilteringBehavior::Unknown);
    CHECK(result.probe_results[0].change_both == ProbeStatus::MissingAlternate);
    CHECK(result.nat_info.filtering_confidence == FilteringConfidence::None);
    CHECK(result.nat_info.destination_dependent == (delta != 0));
    CHECK(result.nat_info.mapping == (delta == 0
                                          ? MappingBehavior::EndpointIndependent
                                          : MappingBehavior::Unknown));
    ApplyExtra(result, response(40000 + 2 * delta, 5001));
    CHECK(result.extra_binding.message &&
          result.extra_binding.local.port() == 5001);
    CHECK(result.probe_results.size() == 3 && result.valid_target_count == 2 &&
          result.distinct_source_count == 2);
    CHECK(result.nat_info.mapped == Addr("203.0.113.1", 40000));
    CHECK(result.probe_results[0].target == a &&
          result.probe_results[1].target == b);
    const StunProbeResult& timeout = result.probe_results[2];
    CHECK(timeout.target == c && timeout.initial_binding.timeout &&
          !timeout.nat_info.mapped);
    CHECK(result.nat_info.nat_type() == (delta == 1 ? NatType::SymmetricEasyInc
                                         : delta == -1
                                             ? NatType::SymmetricEasyDec
                                         : delta == 0 ? NatType::Unknown
                                                      : NatType::Symmetric));
    CHECK(result.nat_info.allocation.kind == (delta == 1    ? P::Incremental
                                              : delta == -1 ? P::Decremental
                                                            : P::Unknown));
    targets = {a, a, c};
    auto single = co_await ProbeNatBehavior(targets, ask, {});
    CHECK(single.valid_target_count == 1 && single.distinct_source_count == 1 &&
          std::string(single.nat_info.Type()) == "Unknown");
  }
  // A split route must not turn two agreeing bindings into symmetric NAT.
  std::vector<Address> split{a, b, c};
  Probe routes = [&](Address t, ChangeRequest, Address) -> coro::Task<Reply> {
    auto r = response(40000);
    if (t == c) {
      r.message->mapped = Addr("203.0.113.9", 50001);
    }
    co_return r;
  };
  auto mixed = co_await ProbeNatBehavior(split, routes, {7});
  CHECK(mixed.multiple_public_ips);
  auto local = mixed.nat_info.local.host();
  auto path = SummarizeNatPath(mixed, local, mixed.nat_info.mapped->host());
  CHECK(path.valid_target_count == 2 && !path.multiple_public_ips);
  CHECK(path.nat_info.mapping == MappingBehavior::EndpointIndependent);
  CHECK(!path.nat_info.destination_dependent && path.nat_info.network.value == 7);
  CHECK(path.nat_info.detected_at == mixed.nat_info.detected_at);
  auto other = SummarizeNatPath(mixed, local, Addr("203.0.113.9", 1).host());
  CHECK(other.valid_target_count == 1 && other.nat_info.nat_type() == NatType::Unknown);
  CHECK(!SummarizeNatPath(mixed, a.host(), mixed.nat_info.mapped->host()).valid_target_count);

  // A configured primary is also the alternate. Its traffic invalidates
  // filtering.
  Model model{3, 3, 1};
  std::vector<Address> collision{model.a, model.other};
  auto observed = co_await ProbeNatBehavior(collision, std::ref(model), {});
  CHECK(observed.nat_info.filtering == FilteringBehavior::Unknown);
  CHECK(observed.probe_results[0].change_both == ProbeStatus::TargetOverlap);

  // Keep the initial reply for diagnostics when the final mapping changes.
  Model expired{3, 3, 1, true};
  std::vector<Address> primary{expired.a};
  auto unstable = co_await ProbeNatBehavior(primary, std::ref(expired), {});
  CHECK(unstable.probe_results.size() == 1 &&
        unstable.valid_target_count == 0 &&
        unstable.distinct_source_count == 0 && !unstable.nat_info.mapped);
  const auto& probe = unstable.probe_results.front();
  CHECK(probe.unstable_binding && probe.initial_binding.message &&
        !probe.nat_info.mapped);
  CHECK(probe.final_check == ProbeStatus::MappingChanged);
  CHECK(probe.nat_info.filtering_confidence == FilteringConfidence::None);

  // Lose only the APDF control reply. A later successful mapping check
  // must not retroactively turn this into evidence of APDF.
  for (bool timeout : {false, true}) {
    int ordinary = 0;
    Probe lost = [&](Address t, ChangeRequest change,
                     Address) -> coro::Task<Reply> {
      if (change != ChangeRequest::None) {
        co_return Reply{{}, {}, true};
      }
      if (t == a && ++ordinary == 2) {
        co_return Reply{{}, {}, timeout};
      }
      auto r = response(40000);
      r.message->other = Addr("192.0.2.2", 3479);
      co_return r;
    };
    auto r = co_await ProbeNatBehavior(primary, lost, {});
    const auto& p = r.probe_results.front();
    CHECK(p.change_both == ProbeStatus::Timeout &&
          p.change_port == ProbeStatus::Timeout);
    CHECK(p.filter_check == (timeout ? ProbeStatus::Timeout : ProbeStatus::Error));
    CHECK(p.final_check == ProbeStatus::Success);
    CHECK(r.nat_info.mapping == MappingBehavior::EndpointIndependent &&
          r.nat_info.nat_type() == NatType::Unknown);
  }

  for (bool conflict : {false, true}) {
    std::vector<Address> pair{a, c};
    Probe ask = [&](Address t, ChangeRequest change,
                    Address) -> coro::Task<Reply> {
      if (conflict && t == c && change != ChangeRequest::None) {
        co_return Reply{{}, {}, true};
      }
      auto r = response(40000);
      r.message->other = Addr(t == a ? "192.0.2.2" : "192.0.2.4", 3479);
      co_return r;
    };
    auto r = co_await ProbeNatBehavior(pair, ask, {});
    CHECK(r.filtering_conflict == conflict);
    CHECK(r.nat_info.filtering_confidence ==
          (conflict ? FilteringConfidence::None
                    : FilteringConfidence::Corroborated));
    CHECK(r.nat_info.nat_type() ==
          (conflict ? NatType::Unknown : NatType::FullCone));
  }
}

Task MultiSocket(base::Executor& e, int loops) {
  auto budget = std::make_shared<PendingBudget>();
  std::vector<IO::Ptr> servers;
  std::vector<IO::Subscription> subscriptions;
  std::vector<Address> targets;
  std::vector<std::shared_ptr<coro::Event>> closed_events;
  for (int i = 0; i < 3; ++i) {
    auto server = Open(e, budget);
    targets.push_back(server->local());
    servers.push_back(server);
    closed_events.push_back(server->closed_event());
    subscriptions.push_back(server->RegisterPacketHandler(100, [i, server](
                                                                   const auto&
                                                                       d) {
      auto msg = Decode(d.payload);
      CHECK(msg && msg->type == MessageType::BindingRequest);
      msg->type = MessageType::BindingSuccess;
      msg->mapped = Addr("203.0.113.8", 40000 + i);
      auto bytes = std::make_shared<std::vector<std::byte>>(Encode(*msg));
      base::ConstBuffer view = *bytes;
      base::Datagram packet{{&view, 1}, d.peer};
      CHECK(server
                ->SendBatch({&packet, 1},
                            [bytes](auto r) { CHECK(r.status.ok()); })
                .ok());
      return true;
    }));
  }
  targets.push_back(targets.front());
  for (int i = 0; i < loops; i++) {
    auto client = Open(e, budget);
    auto closed_event = client->closed_event();
    auto result = co_await DetectNatType(client, targets, {1}, 50);
    CHECK(result.valid_target_count == 3 && result.distinct_source_count == 3 &&
          result.probe_results.size() == 3);
    CHECK(std::string(result.nat_info.Type()) == "Symmetric");
    for (auto& r : result.probe_results) {
      CHECK(r.nat_info.local == client->local());
    }
    CHECK(result.extra_binding.message &&
          result.extra_binding.local.port() != client->local().port());
    client.reset();
    co_await *closed_event;
  }
  subscriptions.clear();
  servers.clear();
  for (auto& d : closed_events) {
    co_await *d;
  }
  std::cout << "multi_target_rounds=" << loops
            << " targets=3 extra_bindings=" << loops << std::endl;
}

Task Channels(base::Executor& e) {
  auto budget = std::make_shared<PendingBudget>();
  budget->total_packets = 1;
  auto a = Open(e, budget), b = Open(e, budget);
  auto da = a->closed_event(), db = b->closed_event();
  auto make = [](IO::Ptr s, Address peer) {
    return TransportChannel::Create(s, s->local(), peer);
  };
  auto x = make(a, b->local()), y = make(b, a->local());
  CHECK(x.ok() && y.ok());
  CHECK(!make(a, b->local()).ok());
  auto remote = Addr("127.0.0.1", 1);
  auto c = TransportChannel::Create(a, a->local(), remote, ChannelId{22});
  CHECK(c.ok());
  CHECK(!TransportChannel::Create(b, b->local(), remote, ChannelId{22}).ok());
  CHECK(!TransportChannel::Create(a, a->local(), remote, ChannelId{23}).ok());
  c->reset();
  int deliveries = 0;
  auto third = Open(e, budget);
  auto closed_event = third->closed_event();
  auto second = TransportChannel::Create(a, a->local(), third->local(), ChannelId{23});
  CHECK(second.ok());
  CHECK((*second)
            ->StartReceive(
                [&](auto) {
                  ++deliveries;
                  second->reset();
                },
                [](auto) { CHECK(false); })
            .ok());
  auto send = make(third, a->local());
  CHECK(send.ok());
  std::array<std::byte, 2> data{};
  base::ConstBuffer buf = data;
  base::Datagram packet{{&buf, 1}, a->local()};
  auto result = co_await (*send)->async_send_batch({&packet, 1});
  CHECK(result.status.ok());
  co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
  CHECK(deliveries == 1 && !*second);
  send->reset();
  third.reset();
  co_await *closed_event;
  base::Datagram d{{&buf, 1}, b->local()};
  CHECK(!(*y)->SendBatch({&d, 1}, [](auto) {}).ok());
  auto sent = co_await (*x)->async_send_batch({&d, 1});
  CHECK(sent.status.ok());
  co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
  CHECK(budget->packets == 1 && budget->bytes == 2);
  d.peer = a->local();
  sent = co_await (*y)->async_send_batch({&d, 1});
  CHECK(sent.status.ok());
  co_await e.WaitFor(base::TimeDelta::FromMilliseconds(10));
  CHECK(budget->packets == 1);
  int received = 0;
  CHECK(
      (*x)->StartReceive([](auto) { CHECK(false); }, [](auto) { CHECK(false); })
          .ok());
  CHECK((*y)->StartReceive(
                [&](base::ReceiveBatch batch) {
                  CHECK(batch.packets()[0].payload.size() == 2);
                  ++received;
                },
                [](auto) { CHECK(false); })
            .ok());
  CHECK(received == 1 && !budget->packets && !budget->bytes);
  (*y)->StopReceive();
  a.reset();
  b.reset();
  bool completed = false;
  CHECK((*y)->SendBatch({&d, 1},
                        [&](auto r) {
                          CHECK(r.status.ok());
                          completed = true;
                        })
            .ok());
  (*x)->StopReceive();
  co_await (*y)->async_close();
  CHECK(completed);
  x->reset();
  co_await *da;
  co_await *db;
  CHECK(budget->ids.empty());
}

Task Reordered(base::Executor& e) {
  auto budget = std::make_shared<PendingBudget>();
  auto client = Open(e, budget), server = Open(e, budget);
  auto dc = client->closed_event(), ds = server->closed_event();
  auto target = server->local();
  std::vector<Message> requests;
  auto subscription = server->RegisterPacketHandler(100, [&](const auto& d) {
    auto request = Decode(d.payload);
    CHECK(request && request->type == MessageType::BindingRequest);
    requests.push_back(*request);
    if (requests.size() == 2) {
      CHECK(requests[0].id != requests[1].id);
      for (int i : {1, 1, 0}) {
        auto response = requests[i];
        response.type = MessageType::BindingSuccess;
        response.mapped = d.peer;
        auto bytes = std::make_shared<std::vector<std::byte>>(Encode(response));
        base::ConstBuffer view = *bytes;
        base::Datagram packet{{&view, 1}, d.peer};
        CHECK(server
                  ->SendBatch({&packet, 1},
                              [bytes](auto r) { CHECK(r.status.ok()); })
                  .ok());
      }
    }
    return true;
  });
  auto [one, two] =
      co_await coro::allOf(Bind(client, target, ChangeRequest::None, target),
                           Bind(client, target, ChangeRequest::None, target));
  CHECK(one.message && two.message && one.message->id != two.message->id);
  CHECK(requests.size() == 2);
  server.reset();
  client.reset();
  co_await *ds;
  co_await *dc;
}

Task Transactions(base::Executor& e, int count) {
  auto budget = std::make_shared<PendingBudget>();
  auto server = Open(e, budget), client = Open(e, budget);
  auto ds = server->closed_event(), dc = client->closed_event();
  auto target = server->local();
  int attempts = 0;
  // The first handler at this priority must run before the consuming handler.
  int observed = 0;
  auto observer = server->RegisterPacketHandler(200, [&](const auto&) {
    ++observed;
    return false;
  });
  // Return an old transaction first, then allow the retransmission through.
  auto drop = server->RegisterPacketHandler(200, [&](auto& request) {
    if (++attempts != 1) {
      return false;
    }
    auto m = Decode(request.payload);
    CHECK(m);
    m->type = MessageType::BindingSuccess;
    m->id[0] ^= std::byte{1};
    m->mapped = target;
    auto bytes = std::make_shared<std::vector<std::byte>>(Encode(*m));
    base::ConstBuffer view = *bytes;
    base::Datagram d{{&view, 1}, request.peer};
    CHECK(server->SendBatch({&d, 1}, [bytes](auto r) { CHECK(r.status.ok()); })
              .ok());
    return true;
  });
  {
    StunServer service;
    CHECK(service.Start({server}).ok());
    auto n = co_await DetectNatType(client, target, {1}, 10);
    CHECK(n.mapped == client->local() &&
          n.mapping == MappingBehavior::Unknown && attempts == 2);
    CHECK(observed == 2);
    observer.reset();
    CHECK(!service.Start({server}).ok());
    auto unsupported = co_await Bind(client, target, ChangeRequest::IpAndPort,
                                     client->local(), 30);
    CHECK(!unsupported.message && !unsupported.timeout && unsupported.error &&
          unsupported.error->code == ErrorCode::UnknownAttribute &&
          unsupported.error->unknown_attributes == std::vector<uint16_t>{3});
    service.Stop();
    CHECK(service.Start({server}).ok());
    std::vector<Address> targets{target};
    NatDetectionResult result =
        co_await DetectNatType(client, targets, {1}, 10);
    CHECK(observed == 2);
    CHECK(result.probe_results.size() == 1 && result.valid_target_count == 1);
    CHECK(result.probe_results.front().target == target &&
          !result.extra_target);
    CHECK(result.nat_info.mapped == n.mapped &&
          result.nat_info.nat_type() == n.nat_type());
    NatCache cache;
    cache.Store(client, n);
    const auto ttl = base::TimeDelta::FromSeconds(10);
    const auto tick = base::TimeDelta::FromMicroseconds(1);
    const auto now = base::Clock::Get()->Now();
    CHECK(n.detected_at.IsInitialized() && n.detected_at <= now);
    CHECK(cache.Lookup(client, {1}, now, ttl));
    CHECK(!cache.Lookup(client, {}, now, ttl));
    CHECK(!cache.Lookup(server, {1}, now, ttl));
    CHECK(!cache.Lookup(client, {2}, now, ttl));
    CHECK(!cache.Lookup(client, {1}, n.detected_at - tick, ttl));
    CHECK(cache.Lookup(client, {1}, n.detected_at + ttl - tick, ttl));
    CHECK(!cache.Lookup(client, {1}, n.detected_at + ttl, ttl));
    auto wrong =
        co_await Bind(client, target, ChangeRequest::None, client->local(), 1);
    CHECK(wrong.timeout);
    // An IPv4 socket cannot send to an IPv6 destination. A send failure
    // must not be mistaken for silence from an alternate response source.
    auto ipv6 = Addr("::1", target.port());
    auto rejected = co_await Bind(client, ipv6, ChangeRequest::None, ipv6, 1);
    CHECK(!rejected.message && !rejected.timeout);
    auto start = base::Clock::Get()->Now();
    int failed = 0;
    attempts = 0;
    for (int i = 0; i < count; ++i) {
      if (i % 100 == 0) {
        client.reset();
        co_await *dc;
        client = Open(e, budget);
        dc = client->closed_event();
      }
      auto reply =
          co_await Bind(client, target, ChangeRequest::None, target, 20);
      if (!reply.message || reply.message->mapped != client->local()) {
        ++failed;
      }
    }
    std::cout << "transactions=" << count << " failed=" << failed
              << " retries=" << attempts - count << " seconds="
              << (base::Clock::Get()->Now() - start).ToMicroseconds() / 1e6
              << std::endl;
    CHECK(!failed);
  }
  server.reset();
  client.reset();
  co_await *ds;
  co_await *dc;
}

Task ServerOptions(base::Executor& e) {
  auto budget = std::make_shared<PendingBudget>();
  auto server = Open(e, budget), client = Open(e, budget);
  auto ds = server->closed_event(), dc = client->closed_event();
  auto target = server->local();
  StunServer service;
  StunServerOptions options;
  options.enable_fingerprint = true;
  options.software = "libp2p-test";
  CHECK(!service.Start({{server, Addr("0.0.0.0", 1)}}, options).ok());
  CHECK(service.Start({{server, {}}}, options).ok());
  auto r = co_await Bind(client, target, ChangeRequest::None, target, 50);
  CHECK(r.message && r.message->fingerprint && r.message->include_mapped &&
        r.message->origin == target && !r.message->other &&
        r.message->software == options.software);
  // Deliberately set a reserved flag to exercise the server's 400 response.
  auto bad =
      co_await Bind(client, target, static_cast<ChangeRequest>(1), target, 50);
  CHECK(!bad.timeout && bad.error && bad.error->code == ErrorCode::BadRequest);
  CHECK(service.stats().malformed_packets == 1);
  service.Stop();

  // Inspect the wire directly since the advertised address intentionally
  // differs from the loopback source accepted by Bind.
  auto external = Addr("192.0.2.8", 4488);
  CHECK(service.Start({{server, external}}, options).ok());
  auto receive = client->RegisterPacketHandler(100, [&](const auto& d) {
    auto m = Decode(d.payload);
    CHECK(m && m->origin == external && m->mapped == client->local());
    return false;
  });
  auto wrong = co_await Bind(client, target, ChangeRequest::None, target, 3);
  CHECK(wrong.timeout && service.stats().binding_requests == 3);
  receive.reset();
  service.Stop();

  for (bool per_ip : {true, false}) {
    options.max_requests_per_ip = per_ip ? 1 : 0;
    options.max_requests_per_second = per_ip ? 0 : 1;
    CHECK(service.Start({{server, {}}}, options).ok());
    auto first = co_await Bind(client, target, ChangeRequest::None, target, 50);
    CHECK(first.message);
    auto limited =
        co_await Bind(client, target, ChangeRequest::None, target, 3);
    CHECK(limited.timeout && service.stats().rate_limited == 3 &&
          service.stats().sent_responses == 1);
    service.Stop();
  }
  options = {};
  options.max_request_bytes = 20;
  CHECK(service.Start({{server, {}}}, options).ok());
  auto large = co_await Bind(client, target, ChangeRequest::Port, target, 3);
  CHECK(large.timeout && service.stats().oversized_packets == 3);
  service.Stop();

  base::SocketOptions tiny;
  tiny.max_pending_send_bytes = 1;
  auto blocked = IO::Open(e, Addr("127.0.0.1", 0), tiny, budget);
  CHECK(blocked.ok() && service.Start({*blocked}).ok());
  auto db = (*blocked)->closed_event();
  auto unavailable = (*blocked)->local();
  auto failed =
      co_await Bind(client, unavailable, ChangeRequest::None, unavailable, 3);
  CHECK(failed.timeout && service.stats().send_failures == 3);
  service.Stop();
  blocked->reset();
  server.reset();
  client.reset();
  co_await *db;
  co_await *ds;
  co_await *dc;

  base::SocketOptions v6;
  v6.address_family = AF_INET6;
  auto a = IO::Open(e, Addr("::1", 0), v6, budget);
  auto b = IO::Open(e, Addr("::1", 0), v6, budget);
  CHECK(a.ok() && b.ok() && service.Start({*a}).ok());
  auto da = (*a)->closed_event(), db6 = (*b)->closed_event();
  auto v6reply =
      co_await Bind(*b, (*a)->local(), ChangeRequest::None, (*a)->local(), 50);
  CHECK(v6reply.message && v6reply.message->mapped == (*b)->local() &&
        v6reply.message->origin == (*a)->local());
  service.Stop();
  a->reset();
  b->reset();
  co_await *da;
  co_await *db6;
}

// Exercise every entry point and both source-selection bits on loopback.
#if defined(__linux__) || defined(_WIN32)
Task Rectangle(base::Executor& e) {
  auto budget = std::make_shared<PendingBudget>();
  std::vector<std::shared_ptr<coro::Event>> closed_events;
  {
    std::vector<IO::Ptr> sockets{Open(e, budget), Open(e, budget)};
    for (int i = 0; i < 2; ++i) {
      auto b = IO::Open(e, Addr("127.0.0.2", sockets[i]->local().port()), {},
                        budget);
      CHECK(b.ok());
      sockets.push_back(*b);
    }
    for (auto& s : sockets) {
      closed_events.push_back(s->closed_event());
    }
    StunServer service;
    CHECK(service.Start(sockets).ok());
    auto client = Open(e, budget);
    closed_events.push_back(client->closed_event());
    for (unsigned i = 0; i < 4; ++i) {
      for (auto change : {ChangeRequest::None, ChangeRequest::Port,
                          ChangeRequest::Ip, ChangeRequest::IpAndPort}) {
        auto source =
            sockets[i ^ (static_cast<unsigned>(change) >> 1)]->local();
        auto r = co_await Bind(client, sockets[i]->local(), change, source, 50);
        CHECK(r.message && r.message->origin == source &&
              r.message->other == sockets[i ^ 3]->local() &&
              r.message->mapped == client->local());
      }
    }
    auto stats = service.stats();
    CHECK(stats.binding_requests == 4 && stats.change_ip_requests == 4 &&
          stats.change_port_requests == 4 && stats.change_both_requests == 4);
    auto n = co_await DetectNatType(client, sockets.front()->local(), {1}, 20);
    CHECK(n.nat_type() == NatType::OpenInternet);
    CHECK(n.mapped == client->local() &&
          n.mapping == MappingBehavior::EndpointIndependent &&
          n.filtering == FilteringBehavior::EndpointIndependent);
    service.Stop();
    std::vector<StunServerSocketConfig> configs;
    for (const auto& s : sockets) {
      configs.push_back({s, {}});
    }
    // A four-address success needs 68 bytes. The smaller 500 response can
    // still reach the client via the original socket.
    StunServerOptions limited;
    limited.max_response_bytes = 60;
    CHECK(service.Start(configs, limited).ok());
    auto rejected =
        co_await Bind(client, sockets[0]->local(), ChangeRequest::IpAndPort,
                      sockets[3]->local(), 50);
    CHECK(!rejected.timeout && rejected.error &&
          rejected.error->code == ErrorCode::ServerError);
    CHECK(service.stats().oversized_packets == 1);
    service.Stop();
    configs[3].advertised = Addr("192.0.2.7", 3479);
    CHECK(!service.Start(configs, {}).ok());
  }
  for (auto& d : closed_events) {
    co_await *d;
  }
}
#endif

Task Run(base::Executor& e, int count) {
  co_await ServerOptions(e);
#if defined(__linux__) || defined(_WIN32)
  co_await Rectangle(e);
#endif
  co_await Models();
  co_await NatDetectionModels();
  co_await MultiSocket(e, std::max(1, count / 100));
  co_await Reordered(e);
  co_await Channels(e);
  co_await Transactions(e, count);
  e.Stop();
}

int main(int argc, char** argv) {
  Codec();
  base::Executor e;
  int count = argc == 2 ? std::atoi(argv[1]) : 500;
  CHECK(count > 0);
  e.Run([&] { return Run(e, count); });
}
