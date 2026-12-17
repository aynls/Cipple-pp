#include "dispatch_request.hpp"

#include <stdexcept>
#include <utility>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"

namespace cipple::message
{
  DispatchRequest::DispatchRequest(const Uuid uuid, entity::EntityMessage entity, const std::int64_t sequence)
    : Message{MessageType::kDispatchRequest, uuid}
      , _entity{std::move(entity)}
      , _sequence{sequence}
  {
    if (_sequence < 0)
    {
      throw std::invalid_argument{"negative dispatch sequence"};
    }
  }

  const entity::EntityMessage& DispatchRequest::entity() const noexcept
  {
    return _entity;
  }

  std::int64_t DispatchRequest::sequence() const noexcept
  {
    return _sequence;
  }

  void DispatchRequest::encode_fields(tcp::BufferWriter& writer) const
  {
    _entity.encode(writer);
    writer.write_i64(_sequence);
  }

  std::unique_ptr<DispatchRequest> DispatchRequest::decode(tcp::BufferReader& reader)
  {
    const auto uuid{Uuid::from_bytes(reader.read_fixed<16>())};
    auto entity{entity::EntityMessage::decode(reader)};
    const auto sequence{reader.read_i64()};
    return std::make_unique<DispatchRequest>(uuid, std::move(entity), sequence);
  }
}
