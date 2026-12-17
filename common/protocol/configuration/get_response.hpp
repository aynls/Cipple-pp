#pragma once
#include <memory>

#include "entity/configuration_state.hpp"
#include "protocol/message.hpp"

namespace cipple::tcp
{
  class BufferReader;
}

namespace cipple::message
{
  class GetResponse final : public Message
  {
  public:
    GetResponse(Uuid uuid, entity::ConfigurationState state) noexcept;

    const entity::ConfigurationState& state() const noexcept;
    static std::unique_ptr<GetResponse> decode(tcp::BufferReader& reader);

  protected:
    void encode_fields(tcp::BufferWriter& writer) const override;

  private:
    entity::ConfigurationState _state;
  };
}
