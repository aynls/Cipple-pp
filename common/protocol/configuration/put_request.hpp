#pragma once
#include <memory>
#include <string>

#include "entity/configuration_write.hpp"
#include "protocol/message.hpp"

namespace cipple::tcp
{
  class BufferReader;
}

namespace cipple::message
{
  class PutRequest final : public Message
  {
  public:
    PutRequest(Uuid uuid, std::string application_name, std::string key, std::string value,
               entity::WriteCondition condition = {});

    const std::string& application_name() const noexcept;
    const std::string& key() const noexcept;
    const std::string& value() const noexcept;
    const entity::WriteCondition& condition() const noexcept;

    static std::unique_ptr<PutRequest> decode(tcp::BufferReader& reader);

  protected:
    void encode_fields(tcp::BufferWriter& writer) const override;

  private:
    std::string _application_name;
    std::string _key;
    std::string _value;
    entity::WriteCondition _condition;
  };
}
