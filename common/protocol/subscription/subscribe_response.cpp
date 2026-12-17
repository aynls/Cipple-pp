#include "subscribe_response.hpp"

#include <stdexcept>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"

namespace cipple::message
{
  SubscribeResponse::SubscribeResponse(const Uuid uuid, const SubscribeStatus status)
    : Message{MessageType::kSubscribeResponse, uuid}
      , _status{status}
  {
    if (status < SubscribeStatus::kAccepted || status > SubscribeStatus::kKeyTooLong)
    {
      throw std::invalid_argument{"invalid subscription status"};
    }
  }

  SubscribeStatus SubscribeResponse::status() const noexcept
  {
    return _status;
  }

  void SubscribeResponse::encode_fields(tcp::BufferWriter& writer) const
  {
    writer.write_u8(static_cast<std::uint8_t>(_status));
  }

  std::unique_ptr<SubscribeResponse> SubscribeResponse::decode(tcp::BufferReader& reader)
  {
    const auto uuid{Uuid::from_bytes(reader.read_fixed<16>())};
    return std::make_unique<SubscribeResponse>(uuid, static_cast<SubscribeStatus>(reader.read_u8()));
  }
}
