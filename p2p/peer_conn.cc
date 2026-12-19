#include "p2p/peer_conn.h"

#include <algorithm>
#include <string_view>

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

size_t PeerConn::PeerIdHash::operator()(const PeerId& id) const noexcept {
  return std::hash<std::string_view>{}(
      {reinterpret_cast<const char*>(id.bytes.data()), id.bytes.size()});
}

PeerConn::PeerConn(base::Executor& executor, std::unique_ptr<Agent> agent)
    : executor_(executor), agent_(std::move(agent)) {}
PeerConn::~PeerConn() = default;

std::shared_ptr<PeerConn> PeerConn::Create(
    Config config,
    base::Executor& executor,
    std::shared_ptr<NatCollector> collector) {
  auto agent = Agent::Create(std::move(config), executor, std::move(collector));
  return std::shared_ptr<PeerConn>(new PeerConn(executor, std::move(agent)));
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
    return self && !self->stopping_ &&
           self->callbacks_.allow_candidate(id, address);
  };
  cb.on_incoming =
      [weak](PeerId id, const NegotiateTraversal&) -> std::optional<ChannelId> {
    auto self = weak.lock();
    if (!self || self->stopping_ || !self->callbacks_.on_incoming) {
      return {};
    }
    // Agent resolves simultaneous open for an existing connecting peer.
    auto it = self->peers_.find(id);
    if (it != self->peers_.end() && it->second.phase != Phase::Connecting) {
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
    if (auto self = weak.lock()) {
      self->peers_.try_emplace(id, tx);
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
  auto it = std::find_if(peers_.begin(), peers_.end(), [tx](const auto& item) {
    return !item.second.channel && item.second.transaction == tx;
  });
  if (it == peers_.end()) {
    return;
  }
  auto id = it->first;
  auto done = it->second.done;
  peers_.erase(it);
  if (callbacks_.on_connect_failed) {
    callbacks_.on_connect_failed(id, reason);
  }
  done->trigger();
}

TransportChannel* PeerConn::Channel(PeerId id) const {
  auto it = peers_.find(id);
  if (stopping_ || it == peers_.end() || it->second.phase != Phase::Connected) {
    return nullptr;
  }
  return it->second.channel.get();
}

void PeerConn::Connected(TraversalResult result) {
  auto id = result.remote_peer;
  auto& peer = peers_.at(id);
  std::erase_if(socket_events_,
                [](const auto& event) { return event->triggered(); });
  socket_events_.insert(std::move(result.socket_closed));
  // The agent may have committed a path just before shutdown began.
  // Never publish a channel that the application cannot use.
  if (stopping_ || peer.phase == Phase::Closing) {
    result.channel.reset();
    Failed(result.transaction_id,
           stopping_ ? FailureReason::kStopped : FailureReason::kCancelled);
    return;
  }
  peer.channel = std::move(result.channel);
  peer.phase = Phase::Connected;
  ConnectionInfo info{id,
                      result.transaction_id,
                      peer.channel->id(),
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
  auto* channel = Channel(id);
  if (!channel || channel->id() != info.channel_id) {
    return;
  }
  auto weak = weak_from_this();
  auto status = channel->StartReceive(
      [weak, id](base::ReceiveBatch batch) {
        if (auto self = weak.lock();
            self && self->Channel(id) && self->callbacks_.on_receive) {
          self->callbacks_.on_receive(id, batch);
        }
      },
      [weak, id](base::Status) {
        if (auto self = weak.lock()) {
          self->Close(id, DisconnectReason::ReceiveError);
        }
      });
  if (!status.ok()) {
    Close(id, DisconnectReason::ReceiveError);
  }
}

coro::Task<void> PeerConn::DrainChannel(std::shared_ptr<PeerConn> self,
                                        PeerId id,
                                        DisconnectReason reason) {
  auto& peer = self->peers_.at(id);
  co_await peer.channel->async_close();
  auto done = peer.done;
  self->peers_.erase(id);
  if (self->callbacks_.on_disconnected) {
    self->callbacks_.on_disconnected(id, reason);
  }
  done->trigger();
}

std::shared_ptr<coro::Event> PeerConn::Close(PeerId id,
                                             DisconnectReason reason) {
  auto it = peers_.find(id);
  if (it == peers_.end()) {
    return {};
  }
  auto& peer = it->second;
  auto done = peer.done;
  if (peer.phase == Phase::Closing) {
    return done;
  }
  peer.phase = Phase::Closing;
  if (peer.channel) {
    peer.channel->StopReceive();
    executor_.Spawn(&DrainChannel, shared_from_this(), id, reason);
  } else {
    // Cancellation may complete synchronously and erase the record.
    agent_->Cancel(peer.transaction);
  }
  return done;
}

coro::Task<void> PeerConn::Drain(std::shared_ptr<PeerConn> self) {
  co_await self->agent_->async_stop();
  while (!self->peers_.empty()) {
    auto done =
        self->Close(self->peers_.begin()->first, DisconnectReason::Stopped);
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

base::Status PeerConn::Connect(PeerId id, const ConnectOptions& options) {
  if (stopping_ || peers_.contains(id)) {
    return base::FailedPreconditionError("stopping or peer already active");
  }
  return agent_->Connect(id, options).status();
}

bool PeerConn::IsConnected(PeerId id) const {
  return Channel(id) != nullptr;
}

size_t PeerConn::ConnectionCount() const {
  if (stopping_) {
    return 0;
  }
  return std::count_if(peers_.begin(), peers_.end(), [](const auto& item) {
    return item.second.phase == Phase::Connected;
  });
}

base::Status PeerConn::Send(PeerId id,
                            base::ConstBuffer buffer,
                            SendCallback cb) {
  if (!cb) {
    return base::InvalidArgumentError("missing send callback");
  }
  return SendBatch(id, {&buffer, 1},
                   [cb = std::move(cb)](base::SendBatchResult result) {
                     cb(std::move(result.status));
                   });
}

base::Status PeerConn::SendBatch(PeerId id,
                                 std::span<const base::ConstBuffer> buffers,
                                 SendBatchCallback cb) {
  auto* channel = Channel(id);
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
    PeerId id,
    std::span<const base::ConstBuffer> buffers) {
  auto* channel = Channel(id);
  if (!channel) {
    return RejectSend();
  }
  std::vector<base::ConstBuffer> copy(buffers.begin(), buffers.end());
  auto packets = Packets(*channel, copy);
  auto task = channel->async_send_batch(packets);
  return SendPackets(std::move(task), std::move(packets), std::move(copy));
}

coro::Task<void> PeerConn::async_disconnect(PeerId id) {
  return Wait(Close(id, DisconnectReason::Local));
}

coro::Task<void> PeerConn::async_stop() {
  return Stop(shared_from_this());
}

}  // namespace p2p
