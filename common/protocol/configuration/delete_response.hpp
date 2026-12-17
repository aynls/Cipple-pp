#pragma once
#include <memory>

#include "entity/configuration_write.hpp"
#include "protocol/message.hpp"

namespace cipple::tcp
{
  class BufferReader;
}

namespace cipple::message
{
  class DeleteResponse final : public Message
  {
  public:
    DeleteResponse(Uuid uuid, entity::WriteResult result);

    const entity::WriteResult& result() const noexcept;

    static std::unique_ptr<DeleteResponse> decode(tcp::BufferReader& reader);

  protected:
    void encode_fields(tcp::BufferWriter& writer) const override;

  private:
    entity::WriteResult _result;
  };
}
