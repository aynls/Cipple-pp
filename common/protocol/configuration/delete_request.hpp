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
  class DeleteRequest final : public Message
  {
  public:
    DeleteRequest(Uuid uuid, std::string application_name, std::string key,
                  entity::WriteCondition condition = {});

    const std::string& application_name() const noexcept;
    const std::string& key() const noexcept;
    const entity::WriteCondition& condition() const noexcept;

    static std::unique_ptr<DeleteRequest> decode(tcp::BufferReader& reader);

  protected:
    void encode_fields(tcp::BufferWriter& writer) const override;

  private:
    std::string _application_name;
    std::string _key;
    entity::WriteCondition _condition;
  };
}
