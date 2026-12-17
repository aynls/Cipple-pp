#pragma once
#include <functional>
#include <optional>

#include "entity/configuration_state.hpp"

namespace cipple::client
{
  // One application's subscription. No payload is retained beyond the callback.
  class Subscription final
  {
  public:
    using Handler = std::function<bool(const entity::ConfigurationState&)>;

    explicit Subscription(Handler apply);
    const std::optional<entity::StateRevision>& accepted() const noexcept;
    bool accept(const entity::ConfigurationState& state) noexcept;

  private:
    Handler _apply;
    std::optional<entity::StateRevision> _accepted;
  };
}
