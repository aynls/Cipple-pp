#include "buffer_writer.hpp"

#include <bit>
#include <limits>
#include <stdexcept>
#include <utility>

namespace cipple::tcp
{
  BufferWriter BufferWriter::counting() noexcept
  {
    BufferWriter writer;
    writer._count = 0;
    return writer;
  }

  bool BufferWriter::count_only(const std::size_t n)
  {
    if (!_count)
    {
      return false;
    }
    if (n > std::numeric_limits<std::size_t>::max() - *_count)
    {
      throw std::length_error{"BufferWriter: encoded size overflow"};
    }
    *_count += n;
    return true;
  }

  void BufferWriter::write_u8(const std::uint8_t value)
  {
    if (!count_only(1))
    {
      _buffer.push_back(value);
    }
  }

  void BufferWriter::write_u32(const std::uint32_t value)
  {
    if (count_only(4))
    {
      return;
    }
    _buffer.push_back(static_cast<std::uint8_t>(value >> 24));
    _buffer.push_back(static_cast<std::uint8_t>(value >> 16));
    _buffer.push_back(static_cast<std::uint8_t>(value >> 8));
    _buffer.push_back(static_cast<std::uint8_t>(value));
  }

  void BufferWriter::write_u64(const std::uint64_t value)
  {
    write_u32(static_cast<std::uint32_t>(value >> 32));
    write_u32(static_cast<std::uint32_t>(value));
  }

  void BufferWriter::write_i32(const std::int32_t value)
  {
    write_u32(std::bit_cast<std::uint32_t>(value));
  }

  void BufferWriter::write_i64(const std::int64_t value)
  {
    write_u64(std::bit_cast<std::uint64_t>(value));
  }

  void BufferWriter::write_bool(const bool value)
  {
    write_u8(value ? 1 : 0);
  }

  void BufferWriter::write_string(const std::string_view value)
  {
    write_u64(static_cast<std::uint64_t>(value.size()));
    write_bytes({reinterpret_cast<const std::uint8_t*>(value.data()), value.size()});
  }

  void BufferWriter::write_bytes(const std::span<const std::uint8_t> value)
  {
    if (!count_only(value.size()) && !value.empty())
    {
      _buffer.insert(_buffer.end(), value.begin(), value.end());
    }
  }

  void BufferWriter::patch_u32(const std::size_t pos, const std::uint32_t value)
  {
    if (pos > _buffer.size() || _buffer.size() - pos < 4)
    {
      throw std::out_of_range{"BufferWriter::patch_u32: position out of range"};
    }
    _buffer[pos] = static_cast<std::uint8_t>(value >> 24);
    _buffer[pos + 1] = static_cast<std::uint8_t>(value >> 16);
    _buffer[pos + 2] = static_cast<std::uint8_t>(value >> 8);
    _buffer[pos + 3] = static_cast<std::uint8_t>(value);
  }

  std::size_t BufferWriter::size() const noexcept
  {
    return _count.value_or(_buffer.size());
  }

  void BufferWriter::clear() noexcept
  {
    if (_count)
    {
      _count = 0;
    }
    _buffer.clear();
  }

  void BufferWriter::reserve(const std::size_t n)
  {
    if (!_count)
    {
      _buffer.reserve(n);
    }
  }

  const std::vector<std::uint8_t>& BufferWriter::bytes() const noexcept
  {
    return _buffer;
  }

  std::vector<std::uint8_t> BufferWriter::take_bytes() noexcept
  {
    return std::exchange(_buffer, {});
  }
}
