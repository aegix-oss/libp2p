#include <iostream>
#include <stdexcept>
#include "base/executor.h"
#include "base/network/network_monitor.h"
#include "p2p.h"
int main() {
  base::Executor executor("p2p-m1");
  executor.Run([&] {
    auto opened = base::NetworkMonitor::Open(executor);
    if (!opened.ok()) {
      throw std::runtime_error(opened.status().ToString());
    }
    auto monitor = std::move(*opened);
    auto status =
        monitor->Start([&](base::StatusOr<base::NetworkSnapshot> value) {
          if (!value.ok()) {
            throw std::runtime_error(value.status().ToString());
          }
          const p2p::NetworkId network{value->generation};
          std::cout << "Network generation " << network.value
                    << ", interfaces " << value->interfaces.size()
                    << '\n';
        });
    if (!status.ok()) {
      throw std::runtime_error(status.ToString());
    }
    monitor->Close();
    bool closed = false;
    status = monitor->WaitClosed([&](base::Status result) {
      if (!result.ok()) {
        throw std::runtime_error(result.ToString());
      }
      closed = true;
    });
    if (!status.ok() || !closed) {
      throw std::runtime_error("Monitor cleanup failed");
    }
    monitor.reset();
    executor.Stop();
  });
}
