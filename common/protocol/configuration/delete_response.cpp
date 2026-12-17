#include "delete_response.hpp"

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"

namespace cipple::message
{
  DeleteResponse::DeleteResponse(const Uuid uuid, const entity::WriteResult result)
    : Message{MessageType::kDeleteResponse, uuid}
      , _result{result}
  {
  }

  const entity::WriteResult& DeleteResponse::result() const noexcept
  {
    return _result;
  }

  void DeleteResponse::encode_fields(tcp::BufferWriter& writer) const
  {
    _result.encode(writer);
  }

  std::unique_ptr<DeleteResponse> DeleteResponse::decode(tcp::BufferReader& reader)
  {
    const auto uuid{Uuid::from_bytes(reader.read_fixed<16>())};
    return std::make_unique<DeleteResponse>(uuid, entity::WriteResult::decode(reader));
  }
}
