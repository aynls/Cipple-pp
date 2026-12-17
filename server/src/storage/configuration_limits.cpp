#include "storage/configuration_limits.hpp"

#include <stdexcept>

namespace cipple::storage
{
  void ConfigurationLimits::validate() const
  {
    if (max_keys <= 0 || max_bytes <= 0)
    {
      throw std::invalid_argument{"Configuration count and byte limits must be positive"};
    }
  }

  bool ConfigurationLimits::operator==(const ConfigurationLimits&) const noexcept = default;
}
