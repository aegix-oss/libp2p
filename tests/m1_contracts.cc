#include <cstdlib>
#include <iostream>
#include <type_traits>
#include "base/executor.h"
#include "p2p.h"
#define CHECK(x)                                   \
  do {                                             \
    if (!(x)) {                                    \
      std::cerr << __LINE__ << ": " << #x << '\n'; \
      std::abort();                                \
    }                                              \
  } while (false)
int main() {
  static_assert(!std::is_convertible_v<p2p::PeerId, p2p::TransactionId>);
  static_assert(!std::is_convertible_v<p2p::SocketId, p2p::ChannelId>);
  auto id = p2p::GenerateTransactionId();
  CHECK(id.ok());
  CHECK(p2p::TransactionId::Parse(id->ToString()).value() == *id);
  CHECK(!p2p::PeerId::Parse(id->ToString()).ok());
  CHECK(!p2p::TransactionId::Parse(std::string(32, 'z')).ok());
  CHECK(p2p::PeerId::Parse(std::string(64, 'A'))->ToString() ==
        std::string(64, 'a'));
  p2p::NetworkContext context;
  CHECK(!context.id() && context.snapshot() == nullptr);
  base::NetworkSnapshot snapshot;
  CHECK(!context.Update(snapshot).ok());
  snapshot.generation = 1;
  CHECK(context.Update(snapshot).value());
  CHECK(!context.Update(snapshot).value());
  snapshot.ipv4_routes_available = true;
  CHECK(!context.Update(snapshot).ok());
  snapshot.generation = 2;
  CHECK(context.Update(snapshot).value());
  CHECK(context.id().value == 2);
  snapshot.generation = 1;
  CHECK(!context.Update(snapshot).ok());
  CHECK(context.id().value == 2);

  base::Executor executor;
  executor.Run([&] {
    p2p::NetworkContext live;
    auto monitor = base::NetworkMonitor::Open(executor);
    CHECK(monitor.ok());
    CHECK((*monitor)
              ->Start([&](base::StatusOr<base::NetworkSnapshot> sample) {
                CHECK(sample.ok() && live.Update(std::move(*sample)).value());
              })
              .ok());
    CHECK(live.id().value == 1 && live.snapshot());
    (*monitor)->Close();
    CHECK((*monitor)->WaitClosed([&](base::Status s) { CHECK(s.ok()); }).ok());
    monitor = base::CancelledError("release before stop");
    executor.Stop();
  });
}
