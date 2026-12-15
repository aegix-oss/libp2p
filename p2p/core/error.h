#ifndef P2P_CORE_ERROR_H_
#define P2P_CORE_ERROR_H_
namespace p2p {
// Local P2P diagnostics. Use base::Status for IO details. These values have no
// defined wire encoding.
enum class FailureReason {
  // No P2P failure was recorded.
  kNone,
  // The remote identity is not authorized for this operation.
  kUnauthorizedPeer,
  // The proposed endpoint or its metadata cannot be used for probing.
  kInvalidCandidate,
  // The original network generation no longer applies to the operation.
  kNetworkChanged,
  // The operation reached its allowed probing limit.
  kProbeBudgetExhausted,
  // The candidate path could not be confirmed for the intended peer.
  kPathValidationFailed,
};
}  // namespace p2p
#endif
