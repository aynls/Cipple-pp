#include "subscribe_request.hpp"

#include <stdexcept>
#include <utility>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"

namespace cipple::message
{
  namespace
  {
    constexpr std::int64_t kUnknown{-1};
  }

  SubscribeRequest::SubscribeRequest(const Uuid uuid, std::string application_name, std::string key,
                                     const std::optional<entity::StateRevision> known)
    : Message{MessageType::kSubscribeRequest, uuid}
      , _application_name{std::move(application_name)}
      , _key{std::move(key)}
      , _known{known}
  {
  }

  const std::string& SubscribeRequest::application_name() const noexcept
  {
    return _application_name;
  }

  const std::string& SubscribeRequest::key() const noexcept
  {
    return _key;
  }

  std::optional<entity::StateRevision> SubscribeRequest::known() const noexcept
  {
    return _known;
  }

  void SubscribeRequest::encode_fields(tcp::BufferWriter& writer) const
  {
    writer.write_string(_application_name);
    writer.write_string(_key);
    if (_known)
    {
      _known->encode(writer);
    }
    else
    {
      writer.write_i64(kUnknown);
      writer.write_i64(0);
    }
  }

  std::unique_ptr<SubscribeRequest> SubscribeRequest::decode(tcp::BufferReader& reader)
  {
    const auto uuid{Uuid::from_bytes(reader.read_fixed<16>())};
    auto application_name{reader.read_string()};
    auto key{reader.read_string()};
    const auto observed{reader.read_i64()};
    const auto modified{reader.read_i64()};
    std::optional<entity::StateRevision> known;
    if (observed != kUnknown || modified != 0)
    {
      known.emplace(observed, modified == 0 ? std::nullopt : std::optional{modified});
    }
    return std::make_unique<SubscribeRequest>(uuid, std::move(application_name), std::move(key), known);
  }
}
