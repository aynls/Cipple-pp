#include "configuration_cache.hpp"

namespace cipple::client
{
  namespace
  {
    std::size_t bytes(const entity::ConfigurationState& state) noexcept
    {
      return 2 * (state.application_name().size() + state.key().size())
        + (state.value() ? state.value()->size() : 0);
    }
  }

  ConfigurationCache::ConfigurationCache(const std::size_t capacity) noexcept : _capacity{capacity}
  {
  }

  const entity::ConfigurationState* ConfigurationCache::find(const entity::ConfigKey& key) const noexcept
  {
    const auto it{_states.find(key)};
    return it == _states.end() ? nullptr : &it->second;
  }

  bool ConfigurationCache::store(const entity::ConfigurationState& state)
  {
    entity::ConfigKey key{state.application_name(), state.key()};
    const auto* previous{find(key)};
    if (previous && previous->revision().observed() >= state.revision().observed())
    {
      return true; // Delayed GET or upstream delivery, including after deletion.
    }
    const auto retained{_bytes - (previous ? bytes(*previous) : 0)};
    if (bytes(state) > _capacity - retained)
    {
      return false;
    }
    _states.insert_or_assign(std::move(key), state);
    _bytes = retained + bytes(state);
    return true;
  }

  void ConfigurationCache::erase(const entity::ConfigKey& key) noexcept
  {
    if (const auto it{_states.find(key)}; it != _states.end())
    {
      _bytes -= bytes(it->second);
      _states.erase(it);
    }
  }
}
