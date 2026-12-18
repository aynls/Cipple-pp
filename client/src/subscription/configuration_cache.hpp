#pragma once

#include <map>

#include "entity/configuration_state.hpp"

namespace cipple::client
{
  class ConfigurationCache final
  {
  public:
    explicit ConfigurationCache(std::size_t capacity) noexcept;
    const entity::ConfigurationState* find(const entity::ConfigKey& key) const noexcept;
    bool store(const entity::ConfigurationState& state);
    void erase(const entity::ConfigKey& key) noexcept;

  private:
    const std::size_t _capacity;
    std::size_t _bytes{0};
    std::map<entity::ConfigKey, entity::ConfigurationState> _states;
  };
}
