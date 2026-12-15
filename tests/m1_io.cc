#include <array>
#include <cstdlib>
#include <iostream>
#include "base/coroutine/dns_awaiter.h"
#include "base/executor.h"
#include "base/network/dns_resolver.h"
#include "base/network/udp_socket.h"
#include "p2p.h"
#define CHECK(x)                                   \
  do {                                             \
    if (!(x)) {                                    \
      std::cerr << __LINE__ << ": " << #x << '\n'; \
      std::abort();                                \
    }                                              \
  } while (false)
namespace coro = base::coro;

coro::Task<void> Exchange(base::Executor& executor, int family) {
  base::SocketOptions options;
  options.address_family = family;
  options.max_pending_send_bytes = 16;
  options.send_segmentation = base::SocketFeature::kDisabled;
  options.receive_coalescing = base::SocketFeature::kDisabled;
  auto sender = base::UdpSocket::Open(executor, options);
  auto receiver = base::UdpSocket::Open(executor, options);
  auto dns = base::DnsResolver::Open(executor);
  CHECK(sender.ok() && receiver.ok() && dns.ok());
  std::vector<std::byte> retained;
  auto id = p2p::GenerateTransactionId();
  CHECK(id.ok());
  co_await coro::try_([&]() -> coro::Task<void> {
    auto resolved = co_await (*dns)->async_resolve(
        family == AF_INET ? "127.0.0.1" : "::1", 3478, family);
    CHECK(resolved.ok() && !resolved->empty());
    const auto host = resolved->front().host();
    CHECK((*sender)->Bind({host, 0}).ok());
    CHECK((*receiver)->Bind({host, 0}).ok());
    auto target = (*receiver)->LocalAddress();
    CHECK(target.ok());
    std::array<std::byte, 17> oversized{};
    base::ConstBuffer rejected_buffer = oversized;
    base::Datagram rejected{{&rejected_buffer, 1}, *target};
    bool rejected_callback = false;
    CHECK(base::IsResourceExhausted((*sender)->SendBatch(
        {&rejected, 1},
        [&](base::SendBatchResult) { rejected_callback = true; })));
    base::ConstBuffer buffer = id->bytes;
    base::Datagram packet{{&buffer, 1}, *target};
    const auto sent = co_await (*sender)->async_send_batch({&packet, 1});
    CHECK(sent.status.ok() && sent.packets.size() == 1);
    CHECK(sent.packets[0].status.ok() &&
          sent.packets[0].bytes == id->bytes.size());
    auto batch = co_await (*receiver)->async_receive_batch();
    CHECK(batch.ok() && batch->size() == 1);
    const auto payload = batch->packets()[0].payload;
    // A synchronous adapter consumes exactly the borrowed bytes. The optional
    // retained copy belongs to this consumer, not to a mandatory core queue.
    auto consume = [&](base::ReceiveBatch view) {
      CHECK(view.packets()[0].payload.data() == payload.data());
      CHECK(std::equal(payload.begin(), payload.end(), id->bytes.begin(),
                       id->bytes.end()));
      retained.assign(payload.begin(), payload.end());
    };
    consume(*batch);
    CHECK(!rejected_callback);
  }).finally([&]() -> coro::Task<void> {
    auto sender_closed = co_await (*sender)->async_close();
    auto receiver_closed = co_await (*receiver)->async_close();
    auto dns_closed = co_await (*dns)->async_close();
    CHECK(sender_closed.ok() && receiver_closed.ok() && dns_closed.ok());
  });
  sender = base::CancelledError("drained");
  receiver = base::CancelledError("drained");
  dns = base::CancelledError("drained");
  CHECK(std::equal(retained.begin(), retained.end(), id->bytes.begin(),
                   id->bytes.end()));
  executor.Stop();
}
int main() {
  for (const int family : {AF_INET, AF_INET6}) {
    base::Executor current;
    current.Run([&] { return Exchange(current, family); });
    base::Executor worker;
    worker.Start();
    worker.Spawn(Exchange, std::ref(worker), family);
    worker.Join();
  }
}
