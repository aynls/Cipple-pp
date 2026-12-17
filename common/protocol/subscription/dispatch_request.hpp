#pragma once
#include <cstdint>
#include <memory>

#include "entity/entity_message.hpp"
#include "protocol/message.hpp"

namespace cipple::tcp
{
  class BufferReader;
}

namespace cipple::message
{
  // 实体和分发序号。实时分发的序号为 0。
  class DispatchRequest final : public Message
  {
  public:
    DispatchRequest(Uuid uuid, entity::EntityMessage entity, std::int64_t sequence);

    const entity::EntityMessage& entity() const noexcept;
    std::int64_t sequence() const noexcept;

    static std::unique_ptr<DispatchRequest> decode(tcp::BufferReader& reader);

  protected:
    void encode_fields(tcp::BufferWriter& writer) const override;

  private:
    friend class RelayDispatch;

    entity::EntityMessage _entity;
    std::int64_t _sequence;
  };
}
