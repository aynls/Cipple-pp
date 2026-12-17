#include "frame_codec.hpp"

#include <limits>
#include <stdexcept>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"
#include "protocol/message.hpp"

namespace cipple::tcp
{
  bool state_fits_frame(const std::size_t application_size, const std::size_t key_size,
                        const std::optional<std::size_t> value_size) noexcept
  {
    // Type, UUID, two string lengths and two revision fields.
    constexpr auto available{kDefaultMaxFrameLength - (1 + 16 + 2 * 8 + 2 * 8)};
    if (application_size > available || key_size > available - application_size)
    {
      return false;
    }
    const auto remaining{available - application_size - key_size};
    return !value_size || (remaining >= 8 && *value_size <= remaining - 8);
  }

  void validate_frame_limit(const std::size_t max_frame_length)
  {
    if (max_frame_length == 0
      || max_frame_length > static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()))
    {
      throw std::invalid_argument{"frame codec: max frame length must be in [1, INT32_MAX]"};
    }
  }

  namespace
  {
    std::vector<std::uint8_t> encode(const message::Message& message, const std::size_t limit, const bool framed)
    {
      // Size the immutable message before allocating or copying any payload.
      const auto length{message.encoded_size()};
      if (length > limit)
      {
        throw std::length_error{"Encoded message exceeds frame limit"};
      }
      BufferWriter writer;
      writer.reserve(length + (framed ? kFrameLengthPrefixSize : 0));
      if (framed)
      {
        writer.write_u32(static_cast<std::uint32_t>(length));
      }
      message.encode(writer);
      return writer.take_bytes();
    }
  }

  std::vector<std::uint8_t> encode_body(const message::Message& message)
  {
    return encode(message, kDefaultMaxFrameLength, false);
  }

  std::vector<std::uint8_t> encode_frame(
    const message::Message& message, const std::size_t max_frame_length)
  {
    validate_frame_limit(max_frame_length);
    return encode(message, max_frame_length, true);
  }

  EncodedFrame encode_frame_shared(
    const message::Message& message, const std::size_t max_frame_length)
  {
    return std::make_shared<const std::vector<std::uint8_t>>(encode_frame(message, max_frame_length));
  }

  std::size_t decode_frame_length(const std::span<const std::uint8_t, kFrameLengthPrefixSize> prefix,
                                  const std::size_t max_frame_length)
  {
    validate_frame_limit(max_frame_length);
    BufferReader reader{prefix};
    const auto signed_length{reader.read_i32()};
    if (signed_length <= 0)
    {
      throw std::invalid_argument{"frame codec: frame length must be positive"};
    }
    const auto length{static_cast<std::size_t>(signed_length)};
    if (length > max_frame_length)
    {
      throw std::length_error{"frame codec: frame length exceeds limit"};
    }
    return length;
  }

  std::optional<FrameView> try_decode_frame(
    const std::span<const std::uint8_t> data, const std::size_t max_frame_length)
  {
    if (data.size() < kFrameLengthPrefixSize)
    {
      validate_frame_limit(max_frame_length);
      return std::nullopt;
    }
    const auto length{decode_frame_length(data.first<kFrameLengthPrefixSize>(), max_frame_length)};
    if (data.size() - kFrameLengthPrefixSize < length)
    {
      return std::nullopt;
    }
    return FrameView{
      .body = data.subspan(kFrameLengthPrefixSize, length),
      .bytes_consumed = kFrameLengthPrefixSize + length
    };
  }
}
