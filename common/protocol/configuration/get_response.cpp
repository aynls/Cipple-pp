#include "get_response.hpp"

#include <utility>

#include "binary/buffer_reader.hpp"

namespace cipple::message
{
  GetResponse::GetResponse(const Uuid uuid, entity::ConfigurationState state) noexcept
    : Message{MessageType::kGetResponse, uuid}
      , _state{std::move(state)}
  {
  }

  const entity::ConfigurationState& GetResponse::state() const noexcept
  {
    return _state;
  }

  void GetResponse::encode_fields(tcp::BufferWriter& writer) const
  {
    _state.encode(writer);
  }

  std::unique_ptr<GetResponse> GetResponse::decode(tcp::BufferReader& reader)
  {
    const auto uuid{Uuid::from_bytes(reader.read_fixed<16>())};
    return std::make_unique<GetResponse>(uuid, entity::ConfigurationState::decode(reader));
  }
}
