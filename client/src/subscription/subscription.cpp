#include "subscription.hpp"

#include <stdexcept>
#include <utility>

namespace cipple::client
{
  Subscription::Subscription(Handler apply)
    : _apply{std::move(apply)}
  {
    if (!_apply)
    {
      throw std::invalid_argument{"subscription requires an application callback"};
    }
  }

  const std::optional<entity::StateRevision>& Subscription::accepted() const noexcept
  {
    return _accepted;
  }

  bool Subscription::accept(const entity::ConfigurationState& state) noexcept
  {
    const auto revision{state.revision()};
    if (_accepted)
    {
      if (revision.observed() < _accepted->observed())
      {
        return true;
      }
      if (revision.modified() == _accepted->modified())
      {
        // Even an unchanged absence can fence out an older, delayed relay.
        _accepted = revision;
        return true;
      }
      if (revision.observed() == _accepted->observed()
          || (revision.modified() && *revision.modified() <= _accepted->observed()))
      {
        return false;
      }
    }
    try
    {
      if (!_apply(state))
      {
        return false;
      }
    }
    catch (...)
    {
      return false;
    }
    _accepted = revision;
    return true;
  }
}
