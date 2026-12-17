#pragma once
#include <chrono>
#include <cstddef>

namespace cipple::server
{
  // Each server enforces its own application socket and subscription limits.
  struct ServerLimits
  {
    std::size_t max_connections{1024};
    std::size_t max_subscriptions_per_connection{256};
    std::size_t max_subscriptions{16'384};
    std::size_t max_subscription_key_bytes{1024};
    std::size_t max_buffer_bytes{256 * 1024 * 1024};
    std::chrono::milliseconds idle_timeout{15'000};

    void validate() const;
  };
}
