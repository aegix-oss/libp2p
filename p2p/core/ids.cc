#include "p2p/core/ids.h"
#include "base/random.h"

namespace p2p {

base::StatusOr<TransactionId> GenerateTransactionId() {
  // Propagate entropy failures so callers never start a transaction with a
  // default or partially filled ID.
  TransactionId result;
  auto status = base::FillSecureRandom(result.bytes);
  if (!status.ok()) {
    return status;
  }
  return result;
}

}  // namespace p2p
