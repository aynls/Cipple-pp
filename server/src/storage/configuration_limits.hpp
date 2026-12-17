#pragma once
#include <cstdint>

namespace cipple::storage
{
  // A replicated state-machine rule, independent of local transport limits.
  struct ConfigurationLimits
  {
    std::int64_t max_keys{65'536};
    std::int64_t max_bytes{256LL << 20};

    void validate() const;
    bool operator==(const ConfigurationLimits&) const noexcept;
  };
}
