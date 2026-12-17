#pragma once
#include "p2p/stun/stun.h"

namespace p2p::detail {
// A valid request may require an error reply. Invalid framing is silent.
std::optional<Message> DecodeRequest(base::ConstBuffer bytes,
                                     std::optional<BindingError>& issue);
}  // namespace p2p::detail
