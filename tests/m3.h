#pragma once
#include <p2p.h>

#include "p2p/core/handshake.h"

namespace m3 {

// A local relay gives the tests deterministic loss without modifying the
// library.
struct Relay {
  p2p::SharedUdpSocket::Ptr io;
  p2p::SharedUdpSocket::Subscription sub;
  p2p::Address a;
  p2p::Address b;
  bool one_way = false;
  bool wrong_token = false;
  int confirm = 0;
  int ack = 0;
  p2p::Challenge selected;

  void Start(base::Executor& e);
};

enum class Case {
  Direct,
  Simultaneous,
  Cone,
  Reverse,
  Combined,
  ConeWins,
  IPv6,
  Fallback,
  DualStackRetry,
  Denied,
  Cancel,
  Timeout,
  Signaling,
  LostConfirm,
  OneWay,
  WrongToken,
  Stop,
  CancelPublish
};

// Each side records callbacks independently to detect duplicate terminal
// events.
struct Side {
  p2p::PeerId id;
  std::unique_ptr<p2p::Agent> agent;
  std::optional<p2p::TraversalResult> result;
  p2p::TransactionId terminal;
  p2p::FailureReason reason{};
  base::coro::Event finished;
  unsigned listener_replies = 0;
  unsigned offers = 0;
  int authorized = 0;
  int states = 0;
  unsigned negotiations = 0;
  unsigned selections = 0;
  bool force_new = false;
  bool measured = false;
  bool unsupported = false;
  std::optional<p2p::TraversalMessage> first;

  void OpenAgent(base::Executor& e, Case mode, int n, p2p::Address server);
  void Start(Side& other, Case mode, Relay* relay);
};

}  // namespace m3
