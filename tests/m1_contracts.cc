#include <cstdlib>
#include <iostream>
#include <type_traits>
#include "base/executor.h"
#include "base/network/network_monitor.h"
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

  base::Executor executor;
  executor.Run([&] {
    p2p::NetworkId network{};
    CHECK(!network);
    auto monitor = base::NetworkMonitor::Open(executor);
    CHECK(monitor.ok());
    CHECK((*monitor)
              ->Start([&](base::StatusOr<base::NetworkSnapshot> sample) {
                CHECK(sample.ok());
                network = p2p::NetworkId{sample->generation};
              })
              .ok());
    auto current = (*monitor)->snapshot();
    CHECK(current.ok() && network.value == 1 &&
          current->generation == network.value);
    (*monitor)->Close();
    CHECK((*monitor)->WaitClosed([&](base::Status s) { CHECK(s.ok()); }).ok());
    monitor = base::CancelledError("release before stop");
    executor.Stop();
  });
}
