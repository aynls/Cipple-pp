#pragma once
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include "entity/configuration_state.hpp"
#include "protocol/message.hpp"

namespace cipple::tcp
{
  class BufferReader;
}

namespace cipple::message
{
  // No revision on a fresh subscription. Reconnects carry the last applied state.
  class SubscribeRequest final : public Message
  {
  public:
    SubscribeRequest(Uuid uuid, std::string application_name, std::string key,
                     std::optional<entity::StateRevision> known = std::nullopt);

    const std::string& application_name() const noexcept;
    const std::string& key() const noexcept;
    std::optional<entity::StateRevision> known() const noexcept;

    static std::unique_ptr<SubscribeRequest> decode(tcp::BufferReader& reader);

  protected:
    void encode_fields(tcp::BufferWriter& writer) const override;

  private:
    std::string _application_name;
    std::string _key;
    std::optional<entity::StateRevision> _known;
  };
}
