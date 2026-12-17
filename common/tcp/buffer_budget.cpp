#include "buffer_budget.hpp"

#include <cassert>
#include <stdexcept>

namespace cipple::tcp
{
  BufferBudget::BufferBudget(const std::size_t max_bytes)
    : _max_bytes{max_bytes}
  {
    if (!max_bytes)
    {
      throw std::invalid_argument{"buffer budget must be positive"};
    }
  }

  std::size_t BufferBudget::used_bytes() const noexcept
  {
    return _used_bytes;
  }

  bool BufferBudget::reserve(const std::size_t bytes) noexcept
  {
    if (bytes > _max_bytes - _used_bytes)
    {
      return false;
    }
    _used_bytes += bytes;
    return true;
  }

  void BufferBudget::release(const std::size_t bytes) noexcept
  {
    assert(bytes <= _used_bytes);
    _used_bytes -= bytes;
  }

  bool BufferBudget::reserve_frame(const EncodedFrame& frame)
  {
    const auto [entry, inserted]{_writers.try_emplace(frame.get(), 0)};
    if (inserted && !reserve(frame->capacity()))
    {
      _writers.erase(entry);
      return false;
    }
    ++entry->second;
    return true;
  }

  void BufferBudget::release_frame(const EncodedFrame& frame) noexcept
  {
    const auto entry{_writers.find(frame.get())};
    assert(entry != _writers.end());
    if (--entry->second == 0)
    {
      release(frame->capacity());
      _writers.erase(entry);
    }
  }
}
