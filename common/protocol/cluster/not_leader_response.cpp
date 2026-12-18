#include "not_leader_response.hpp"

#include <stdexcept>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"

namespace cipple::message
{
  NotLeaderResponse::NotLeaderResponse(const Uuid request_id, const std::uint32_t leader_id, const std::uint64_t term)
    : Message{MessageType::kNotLeaderResponse, request_id}
      , _leader_id{leader_id}
      , _term{term}
  {
    if (!leader_id || leader_id > 0x7fffffffu || !term)
    {
      throw std::invalid_argument{"invalid leader hint"};
    }
  }

  std::uint64_t NotLeaderResponse::term() const noexcept
  {
    return _term;
  }

  std::uint32_t NotLeaderResponse::leader_id() const noexcept
  {
    return _leader_id;
  }

  void NotLeaderResponse::encode_fields(tcp::BufferWriter& writer) const
  {
    writer.write_u32(_leader_id);
    writer.write_u64(_term);
  }

  std::unique_ptr<NotLeaderResponse> NotLeaderResponse::decode(tcp::BufferReader& reader)
  {
    const auto uuid{Uuid::from_bytes(reader.read_fixed<16>())};
    const auto leader{reader.read_u32()};
    return std::make_unique<NotLeaderResponse>(uuid, leader, reader.read_u64());
  }
}
