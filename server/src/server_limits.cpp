#include "server_limits.hpp"

#include <stdexcept>

#include "protocol/frame_codec.hpp"

namespace cipple::server
{
  void ServerLimits::validate() const
  {
    if (!max_connections || !max_subscriptions_per_connection || !max_subscriptions)
    {
      throw std::invalid_argument{"connection and subscription limits must be positive"};
    }
    if (idle_timeout <= std::chrono::milliseconds::zero()
        || idle_timeout > std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::duration::max()))
    {
      throw std::invalid_argument{"server connection idle timeout is outside the supported range"};
    }
    if (!max_subscription_key_bytes || max_subscription_key_bytes > tcp::kDefaultMaxFrameLength)
    {
      throw std::invalid_argument{"subscription key byte limit must be positive and fit in one frame"};
    }
    if (!max_buffer_bytes)
    {
      throw std::invalid_argument{"server buffer byte limit must be positive"};
    }
  }
}
