#pragma once
#include <cstdint>
#include <memory>

#include "protocol/message.hpp"

namespace cipple::tcp
{
  class BufferReader;
}

namespace cipple::message
{
  class NotLeaderResponse final : public Message
  {
  public:
    NotLeaderResponse(Uuid request_id, std::uint32_t leader_id, std::uint64_t term);

    std::uint32_t leader_id() const noexcept;

    static std::unique_ptr<NotLeaderResponse> decode(tcp::BufferReader& reader);

    std::uint64_t term() const noexcept;

  protected:
    void encode_fields(tcp::BufferWriter& writer) const override;

  private:
    std::uint32_t _leader_id;
    std::uint64_t _term;
  };
}
