#include "p2p/signalling/signalling.h"

int main() {
  using namespace p2p;
  PeerId sender, receiver, stranger;
  sender.bytes[0] = std::byte{1};
  receiver.bytes[0] = std::byte{2};
  stranger.bytes[0] = std::byte{3};
  TraversalMessage request{};
  request.local_peer = sender;
  request.remote_peer = receiver;
  request.transaction_id.bytes[0] = std::byte{1};
  request.session_token.bytes[0] = std::byte{2};
  request.request_id = 7;
  request.type = Operation::NegotiateTraversal;
  request.kind = MessageKind::Request;
  base::IpAddress v4, v6;
  if (!v4.FromString("127.0.0.1") || !v6.FromString("::1")) {
    return 8;
  }
  NegotiateTraversal offer;
  offer.candidates = {{1, {v4, 1234}}, {3, {v6, 5678}}};
  offer.capabilities = {NatType::SymmetricEasyInc, true, true, true};
  request.payload = offer;
  auto frame = EncodeSignal(request);
  if (!frame) {
    return 9;
  }
  auto decoded = DecodeSignal(*frame);
  if (!decoded || std::get<NegotiateTraversal>(decoded->payload) != offer ||
      EncodeSignal(*decoded) != frame) {
    return 10;
  }
  for (size_t i = 0; i < frame->size(); ++i) {
    if (DecodeSignal(std::span<const std::byte>(*frame).first(i))) {
      return 11;
    }
  }
  auto corrupt = *frame;
  corrupt.push_back(std::byte{0});
  if (DecodeSignal(corrupt)) {
    return 12;
  }
  corrupt = *frame;
  corrupt[3] = std::byte{2};
  if (DecodeSignal(corrupt)) {
    return 13;
  }
  corrupt = *frame;
  corrupt.back() = std::byte{2};
  if (DecodeSignal(corrupt)) {
    return 14;
  }
  auto error =
      PunchSignaling::Response(request, TraversalError{FailureReason::kBusy});
  auto encoded_error = EncodeSignal(error);
  if (!encoded_error) {
    return 15;
  }
  auto decoded_error = DecodeSignal(*encoded_error);
  if (!decoded_error ||
      std::get<TraversalError>(decoded_error->payload).reason !=
          FailureReason::kBusy) {
    return 16;
  }
  auto route = [&] { return ClassifySignal(receiver, sender, request); };
  if (route() != SignalRoute::Negotiation ||
      ClassifySignal(receiver, stranger, request) != SignalRoute::Drop ||
      ClassifySignal(stranger, sender, request) != SignalRoute::Drop) {
    return 1;
  }
  auto reply = PunchSignaling::Response(request, TraversalNegotiated{});
  if (ClassifySignal(sender, receiver, reply) != SignalRoute::Response ||
      reply.transaction_id != request.transaction_id ||
      reply.session_token != request.session_token ||
      reply.request_id != request.request_id || reply.type != request.type) {
    return 2;
  }
  request.type = Operation::SelectPunchListener;
  if (EncodeSignal(request)) {
    return 17;
  }
  request.payload = SelectPunchListener{};
  if (route() != SignalRoute::Request) {
    return 3;
  }
  request.type = Operation::SendPunchPacketCone;
  request.payload = SendPunchPacketCone{};
  if (route() != SignalRoute::Request) {
    return 4;
  }
  request.type = Operation::SendPunchPacketHardSym;
  request.payload = SendPunchPacketHardSym{};
  if (EncodeSignal(request)) {
    return 18;
  }
  if (route() != SignalRoute::Unsupported) {
    return 5;
  }
  request.request_id = 0;
  if (route() != SignalRoute::Drop) {
    return 6;
  }
  request.request_id = 7;
  request.session_token = {};
  if (route() != SignalRoute::Drop) {
    return 7;
  }
  return 0;
}
