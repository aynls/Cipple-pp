#include "put_response.hpp"

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"

namespace cipple::message
{
  PutResponse::PutResponse(const Uuid uuid, const entity::WriteResult result)
    : Message{MessageType::kPutResponse, uuid}
      , _result{result}
  {
  }

  const entity::WriteResult& PutResponse::result() const noexcept
  {
    return _result;
  }

  void PutResponse::encode_fields(tcp::BufferWriter& writer) const
  {
    _result.encode(writer);
  }

  std::unique_ptr<PutResponse> PutResponse::decode(tcp::BufferReader& reader)
  {
    const auto uuid{Uuid::from_bytes(reader.read_fixed<16>())};
    return std::make_unique<PutResponse>(uuid, entity::WriteResult::decode(reader));
  }
}
