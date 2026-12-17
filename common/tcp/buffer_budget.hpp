#pragma once
#include <cstddef>
#include <unordered_map>

#include "protocol/frame_codec.hpp"

namespace cipple::tcp
{
  // Shared by the sessions on one I/O thread. Each outstanding write keeps
  // its immutable frame alive, so its address is stable until the final release.
  class BufferBudget final
  {
  public:
    explicit BufferBudget(std::size_t max_bytes);
    BufferBudget(const BufferBudget&) = delete;
    BufferBudget& operator=(const BufferBudget&) = delete;
    std::size_t used_bytes() const noexcept;

  private:
    friend class Session;

    bool reserve(std::size_t bytes) noexcept;
    void release(std::size_t bytes) noexcept;
    bool reserve_frame(const EncodedFrame& frame);
    void release_frame(const EncodedFrame& frame) noexcept;

    const std::size_t _max_bytes;
    std::size_t _used_bytes{0};
    std::unordered_map<EncodedFrame::element_type*, std::size_t> _writers;
  };
}
