#include "p2p/punch/punch_policy.h"

namespace p2p {

PunchMethod PunchPolicy::Method(NatType local, NatType remote, bool symmetric) {
  using enum PunchMethod;
  auto easy = [](NatType type) {
    return type == NatType::SymmetricEasyInc ||
           type == NatType::SymmetricEasyDec;
  };
  auto sym = [&](NatType type) {
    return easy(type) || type == NatType::Symmetric ||
           type == NatType::SymUdpFirewall;
  };
  // EasyTier filters local Open before creating tasks. Unknown is tested
  // before remote Open and therefore the two directions are asymmetric.
  if (local == NatType::OpenInternet) {
    return None;
  }
  if (!symmetric && sym(local)) {
    return sym(remote) ? None : ConeToCone;
  }
  if (remote == NatType::Unknown) {
    return sym(local) ? SymToCone : ConeToCone;
  }
  if (local == NatType::Unknown) {
    return sym(remote) ? None : ConeToCone;
  }
  if (remote == NatType::OpenInternet) {
    return None;
  }
  if (!sym(remote)) {
    return sym(local) ? SymToCone : ConeToCone;
  }
  return easy(local) && easy(remote) ? EasySymToEasySym : None;
}

PunchDecision PunchPolicy::Select(PeerId initiator,
                                  PunchCapabilities first,
                                  PeerId responder,
                                  PunchCapabilities second) {
  using enum PunchMethod;
  const bool cone = first.cone && second.cone;
  auto select = [&](bool symmetric) -> PunchDecision {
    auto forward = Method(first.nat, second.nat, symmetric);
    auto reverse = Method(second.nat, first.nat, symmetric);
    auto method = forward == None ? reverse : forward;
    if (method == None || (method == ConeToCone && !cone)) {
      return {};
    }
    PeerId active = forward == None ? responder : initiator;
    if (method == EasySymToEasySym && responder.bytes < initiator.bytes) {
      active = responder;
    }
    return {method, active,
            method != ConeToCone && cone && first.try_cone_before_sym &&
                second.try_cone_before_sym};
  };
  auto decision = select(true);
  // Re-evaluate with the disabled-symmetric rules at most once.
  if ((decision.method == SymToCone &&
       !(first.single_sym && second.single_sym)) ||
      (decision.method == EasySymToEasySym &&
       !(first.both_easy && second.both_easy))) {
    return select(false);
  }
  return decision;
}

}  // namespace p2p
