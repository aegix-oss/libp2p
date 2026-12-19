#include "p2p/peer_conn.h"

#include <algorithm>

namespace p2p {
namespace coro = base::coro;

namespace {
base::Status NotConnected() {
  return base::FailedPreconditionError("peer is not connected");
}

std::vector<base::Datagram> Packets(
    const TransportChannel& channel,
    std::span<const base::ConstBuffer> buffers) {
  std::vector<base::Datagram> packets;
  packets.reserve(buffers.size());
  for (const auto& buffer : buffers) {
    base::Datagram packet{{&buffer, 1}, channel.remote_address()};
    packet.source_address = channel.local_address().host();
    packets.push_back(packet);
  }
  return packets;
}
coro::Task<void> Wait(std::shared_ptr<coro::Event> done) {
  if (done) {
    co_await *done;
  }
}
}  // namespace

PeerConn::PeerConn(base::Executor& executor,
                   PeerId remote,
                   std::unique_ptr<Agent> agent)
    : executor_(executor), agent_(std::move(agent)), remote_(remote) {
  agent_->signalling().bound_peer_ = remote_;
}
PeerConn::~PeerConn() = default;

std::shared_ptr<PeerConn> PeerConn::Create(
    Config config,
    base::Executor& executor,
    PeerId remote,
    std::shared_ptr<NatCollector> collector) {
  if (remote.empty() || remote == config.local_peer_id) {
    return {};
  }
  auto agent = Agent::Create(std::move(config), executor, std::move(collector));
  return std::shared_ptr<PeerConn>(
      new PeerConn(executor, remote, std::move(agent)));
}

void PeerConn::SetCallbacks(Callbacks callbacks) {
  if (!started_ && !stopping_) {
    callbacks_ = std::move(callbacks);
  }
}

Signalling& PeerConn::signalling() {
  return agent_->signalling();
}

base::Status PeerConn::Start() {
  if (started_ || stopping_ || !callbacks_.allow_candidate) {
    return base::FailedPreconditionError(
        "check lifecycle and candidate policy");
  }

  auto weak = weak_from_this();
  p2p::Callbacks cb;
  cb.allow_candidate = [weak](PeerId id, Address address) {
    auto self = weak.lock();
    return self && id == self->remote_ && !self->stopping_ &&
           self->callbacks_.allow_candidate(id, address);
  };
  cb.on_incoming =
      [weak](PeerId id, const NegotiateTraversal&) -> std::optional<ChannelId> {
    auto self = weak.lock();
    if (!self || id != self->remote_ || self->stopping_ ||
        !self->callbacks_.on_incoming) {
      return {};
    }
    // Agent resolves simultaneous open for this same participant.
    if (self->phase_ != Phase::Idle && self->phase_ != Phase::Connecting) {
      return {};
    }
    if (!self->callbacks_.on_incoming(id)) {
      return {};
    }
    return ChannelId{};
  };
  cb.on_nat_changed = [weak](const NatInfo& info) {
    if (auto self = weak.lock(); self && self->callbacks_.on_nat_changed) {
      self->callbacks_.on_nat_changed(info);
    }
  };
  cb.on_traversal_started = [weak](PeerId id, TransactionId tx) {
    if (auto self = weak.lock(); self && id == self->remote_) {
      self->transaction_ = tx;
      self->done_ = std::make_shared<coro::Event>();
      self->phase_ = Phase::Connecting;
    }
  };
  cb.on_failed = [weak](TransactionId tx, FailureReason reason) {
    if (auto self = weak.lock()) {
      self->Failed(tx, reason);
    }
  };
  cb.on_traversal_succeeded = [weak](TraversalResult result) {
    if (auto self = weak.lock()) {
      self->Connected(std::move(result));
    }
  };
  agent_->SetCallbacks(std::move(cb));
  auto status = agent_->Start();
  started_ = status.ok();
  return status;
}

void PeerConn::Failed(TransactionId tx, FailureReason reason) {
  if (!done_ || channel_ || transaction_ != tx) {
    return;
  }
  auto done = std::move(done_);
  phase_ = Phase::Idle;
  if (callbacks_.on_connect_failed) {
    callbacks_.on_connect_failed(remote_, reason);
  }
  done->trigger();
}

TransportChannel* PeerConn::Channel() const {
  return !stopping_ && phase_ == Phase::Connected ? channel_.get() : nullptr;
}

void PeerConn::Connected(TraversalResult result) {
  auto id = result.remote_peer;
  std::erase_if(socket_events_,
                [](const auto& event) { return event->triggered(); });
  socket_events_.insert(std::move(result.socket_closed));
  if (id != remote_ || result.transaction_id != transaction_ || !done_ ||
      channel_) {
    return;
  }
  // The agent may have committed a path just before shutdown began.
  // Never publish a channel that the application cannot use.
  if (stopping_ || phase_ == Phase::Closing) {
    result.channel.reset();
    Failed(result.transaction_id,
           stopping_ ? FailureReason::kStopped : FailureReason::kCancelled);
    return;
  }
  channel_ = std::move(result.channel);
  phase_ = Phase::Connected;
  ConnectionInfo info{id,
                      result.transaction_id,
                      channel_->id(),
                      result.local_address,
                      result.remote_address,
                      result.local_nat_type,
                      result.remote_nat_type,
                      result.connection_method,
                      result.punch_duration};
  if (callbacks_.on_connected) {
    callbacks_.on_connected(info);
  }

  // User code can disconnect inline. StartReceive can replay data inline too.
  auto* channel = Channel();
  if (!channel || channel->id() != info.channel_id) {
    return;
  }
  auto weak = weak_from_this();
  auto status = channel->StartReceive(
      [weak, id](base::ReceiveBatch batch) {
        if (auto self = weak.lock();
            self && self->Channel() && self->callbacks_.on_receive) {
          self->callbacks_.on_receive(id, batch);
        }
      },
      [weak](base::Status) {
        if (auto self = weak.lock()) {
          self->Close(DisconnectReason::ReceiveError);
        }
      });
  if (!status.ok()) {
    Close(DisconnectReason::ReceiveError);
  }
}

coro::Task<void> PeerConn::DrainChannel(std::shared_ptr<PeerConn> self,
                                        DisconnectReason reason) {
  co_await self->channel_->async_close();
  self->channel_.reset();
  auto done = std::move(self->done_);
  self->phase_ = Phase::Idle;
  if (self->callbacks_.on_disconnected) {
    self->callbacks_.on_disconnected(self->remote_, reason);
  }
  done->trigger();
}

std::shared_ptr<coro::Event> PeerConn::Close(DisconnectReason reason) {
  if (phase_ == Phase::Idle || phase_ == Phase::Closing) {
    return done_;
  }
  auto done = done_;
  phase_ = Phase::Closing;
  if (channel_) {
    channel_->StopReceive();
    executor_.Spawn(&DrainChannel, shared_from_this(), reason);
  } else {
    agent_->Cancel(transaction_);
  }
  return done;
}

coro::Task<void> PeerConn::Drain(std::shared_ptr<PeerConn> self) {
  co_await self->agent_->async_stop();
  if (auto done = self->Close(DisconnectReason::Stopped)) {
    co_await *done;
  }
  for (auto& event : self->socket_events_) {
    co_await *event;
  }
  self->socket_events_.clear();
  self->stopped_.trigger();
}

coro::Task<void> PeerConn::Stop(std::shared_ptr<PeerConn> self) {
  if (!self->stopping_) {
    self->stopping_ = true;
    self->executor_.Spawn(&Drain, self);
  }
  co_await self->stopped_;
}

base::Status PeerConn::DetectNat() {
  return agent_->DetectNat();
}

NatInfo PeerConn::GetNatInfo() const {
  return agent_->GetNatInfo();
}

void PeerConn::NotifyNetworkChanged(NetworkId network) {
  agent_->NotifyNetworkChanged(network);
}

Statistics PeerConn::GetStatistics() const {
  return agent_->GetStatistics();
}

base::Status PeerConn::Connect(const ConnectOptions& options) {
  if (!started_ || stopping_ || phase_ != Phase::Idle) {
    return base::FailedPreconditionError(
        "not running or connection already active");
  }
  return agent_->Connect(remote_, options).status();
}

bool PeerConn::IsConnected() const {
  return Channel() != nullptr;
}

base::Status PeerConn::Send(base::ConstBuffer buffer, SendCallback cb) {
  if (!cb) {
    return base::InvalidArgumentError("missing send callback");
  }
  return SendBatch({&buffer, 1},
                   [cb = std::move(cb)](base::SendBatchResult result) {
                     cb(std::move(result.status));
                   });
}

base::Status PeerConn::SendBatch(std::span<const base::ConstBuffer> buffers,
                                 SendBatchCallback cb) {
  auto* channel = Channel();
  if (!channel) {
    return NotConnected();
  }
  return channel->SendBatch(Packets(*channel, buffers), std::move(cb));
}

namespace {
// Keep descriptors in the coroutine frame. Bind the operation to the original
// channel before suspension, even if the caller reconnects to the same peer.
coro::Task<base::SendBatchResult> SendPackets(
    coro::Task<base::SendBatchResult> task,
    std::vector<base::Datagram> packets,
    std::vector<base::ConstBuffer> buffers) {
  co_return co_await std::move(task);
}

coro::Task<base::SendBatchResult> RejectSend() {
  co_return base::SendBatchResult{NotConnected(), {}};
}
}  // namespace

coro::Task<base::SendBatchResult> PeerConn::async_send_batch(
    std::span<const base::ConstBuffer> buffers) {
  auto* channel = Channel();
  if (!channel) {
    return RejectSend();
  }
  std::vector<base::ConstBuffer> copy(buffers.begin(), buffers.end());
  auto packets = Packets(*channel, copy);
  auto task = channel->async_send_batch(packets);
  return SendPackets(std::move(task), std::move(packets), std::move(copy));
}

coro::Task<void> PeerConn::async_disconnect() {
  return Wait(Close(DisconnectReason::Local));
}

coro::Task<void> PeerConn::async_stop() {
  return Stop(shared_from_this());
}

}  // namespace p2p
