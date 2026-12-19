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
  // The caller explicitly cancelled this transaction through Agent::Cancel.
  kCancelled,
  // The overall traversal deadline expired before channel publication.
  kTimeout,
  // The responder reached its capacity limit or detected a conflicting
  // transaction for the same peer or transaction ID.
  kBusy,
  // The responder does not implement the requested traversal operation.
  kUnsupported,
  // The application reported a signaling send failure via NotifySendFailure.
  kSignalingFailed,
  // A candidate socket failed to receive, or the local system could not
  // initialize a probe challenge or generate a confirmation nonce.
  kSocketError,
  // Agent shutdown interrupted this transaction before channel publication.
  kStopped,
};
}  // namespace p2p
#endif
