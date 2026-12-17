#include "dispatch_request.hpp"

#include <utility>

#include "binary/buffer_reader.hpp"

namespace cipple::message
{
  DispatchRequest::DispatchRequest(const Uuid uuid, entity::ConfigurationState state) noexcept
    : Message{MessageType::kDispatchRequest, uuid}
      , _state{std::move(state)}
  {
  }

  const entity::ConfigurationState& DispatchRequest::state() const noexcept
  {
    return _state;
  }

  void DispatchRequest::encode_fields(tcp::BufferWriter& writer) const
  {
    _state.encode(writer);
  }

  std::unique_ptr<DispatchRequest> DispatchRequest::decode(tcp::BufferReader& reader)
  {
    const auto uuid{Uuid::from_bytes(reader.read_fixed<16>())};
    return std::make_unique<DispatchRequest>(uuid, entity::ConfigurationState::decode(reader));
  }
}
