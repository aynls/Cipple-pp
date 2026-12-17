#include "delete_request.hpp"

#include <utility>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"

namespace cipple::message
{
  DeleteRequest::DeleteRequest(const Uuid uuid, std::string application_name, std::string key,
                               const entity::WriteCondition condition)
    : Message{MessageType::kDeleteRequest, uuid}
      , _application_name{std::move(application_name)}
      , _key{std::move(key)}
      , _condition{condition}
  {
  }

  const std::string& DeleteRequest::application_name() const noexcept
  {
    return _application_name;
  }

  const std::string& DeleteRequest::key() const noexcept
  {
    return _key;
  }

  const entity::WriteCondition& DeleteRequest::condition() const noexcept
  {
    return _condition;
  }

  void DeleteRequest::encode_fields(tcp::BufferWriter& writer) const
  {
    writer.write_string(_application_name);
    writer.write_string(_key);
    _condition.encode(writer);
  }

  std::unique_ptr<DeleteRequest> DeleteRequest::decode(tcp::BufferReader& reader)
  {
    const auto uuid{Uuid::from_bytes(reader.read_fixed<16>())};
    auto application_name{reader.read_string()};
    auto key{reader.read_string()};
    const auto condition{entity::WriteCondition::decode(reader)};
    return std::make_unique<DeleteRequest>(uuid, std::move(application_name), std::move(key), condition);
  }
}
