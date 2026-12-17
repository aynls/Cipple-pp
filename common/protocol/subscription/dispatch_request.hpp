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
  class DispatchRequest final : public Message
  {
  public:
    DispatchRequest(Uuid uuid, entity::ConfigurationState state) noexcept;

    const entity::ConfigurationState& state() const noexcept;
    static std::unique_ptr<DispatchRequest> decode(tcp::BufferReader& reader);

  protected:
    void encode_fields(tcp::BufferWriter& writer) const override;

  private:
    friend class RelayDispatch;
    entity::ConfigurationState _state;
  };
}
