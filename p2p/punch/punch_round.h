#pragma once
#include "p2p/punch/punch_types.h"
namespace p2p::rounds {
// Odd IDs belong to direct candidates. Each round reserves four even
// IDs for the initial selection and three fresh Busy retries.
inline constexpr unsigned kRetries = 3;
inline constexpr unsigned kExtra = 2;
inline constexpr unsigned kCount = 2 + kExtra;
constexpr uint64_t Pair(unsigned round, unsigned retry = 0) {
  return 2 + 8 * round + 2 * retry;
}
constexpr unsigned Index(uint64_t id) {
  return static_cast<unsigned>((id - 2) / 8);
}
constexpr bool Valid(uint64_t id) {
  return id && id % 2 == 0 && id < Pair(kCount);
}
}  // namespace p2p::rounds
