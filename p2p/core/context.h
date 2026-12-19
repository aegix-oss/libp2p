#pragma once

#include <functional>
#include <memory>
#include <utility>

#include "base/clock.h"
#include "p2p/core/address.h"
#include "p2p/core/shared_udp_socket.h"

namespace p2p {
class SocketPool;

// One per traversal. Direct and Punch borrow this context until Execute
// joins both branches. Callbacks may capture the task and its coroutine frame.
struct Context {
  explicit Context(base::Executor& executor,
                   SocketPool& pool,
                   base::SocketOptions options,
                   std::shared_ptr<PendingBudget> budget,
                   base::Timestamp deadline,
                   std::function<bool()> running,
                   std::function<bool(Address)> allowed,
                   std::function<void(SocketId)> subscribe,
                   std::function<base::coro::Task<void>(uint64_t)> probe)
      : executor(executor),
        pool(pool),
        options(std::move(options)),
        budget(std::move(budget)),
        deadline(deadline),
        running(std::move(running)),
        allowed(std::move(allowed)),
        subscribe(std::move(subscribe)),
        probe(std::move(probe)) {}

  // Borrow the task's executor for socket I/O, callbacks and retry timers.
  base::Executor& executor;

  // Task-owned registry of newly opened sockets and borrowed listeners.
  // Socket IDs are meaningful only within this pool.
  SocketPool& pool;

  // Socket defaults copied for this traversal. Each bind selects its family.
  base::SocketOptions options;

  // Shared limits on application data queued before channel reception starts.
  // Published channels may retain this budget beyond the traversal.
  std::shared_ptr<PendingBudget> budget;

  // Absolute monotonic deadline shared by all attempts, including retries.
  base::Timestamp deadline;

  // False when the task stops or a selected pair ends competing probes.
  std::function<bool()> running;

  // Validate the remote endpoint and apply the application's policy for
  // this peer. Direct supports both address families. Punch narrows to IPv4.
  std::function<bool(Address)> allowed;

  // Install the task's receive handler once per registered socket. The task
  // removes the subscription before draining outstanding handshake replies.
  std::function<void(SocketId)> subscribe;

  // Send one handshake probe for a candidate pair ID, distinct from SocketId.
  // The caller schedules retries. Sending alone does not prove reachability.
  std::function<base::coro::Task<void>(uint64_t)> probe;

  // Install the task's receive handler before exposing a usable socket.
  base::StatusOr<SocketId> OpenSocket(base::IpAddress ip);
  SocketId AttachSocket(SharedUdpSocket::Ptr socket);
};

}  // namespace p2p
