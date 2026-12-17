#pragma once
#include <cstdint>
#include <memory>

#include "protocol/message.hpp"

namespace cipple::tcp
{
  class BufferReader;
}

namespace cipple::message
{
  enum class SubscribeStatus : std::uint8_t
  {
    kAccepted = 1,
    kConnectionLimit = 2,
    kServerBusy = 3,
    kKeyTooLong = 4,
  };

  class SubscribeResponse final : public Message
  {
  public:
    SubscribeResponse(Uuid uuid, SubscribeStatus status);

    SubscribeStatus status() const noexcept;

    static std::unique_ptr<SubscribeResponse> decode(tcp::BufferReader& reader);

  protected:
    void encode_fields(tcp::BufferWriter& writer) const override;

  private:
    SubscribeStatus _status;
  };
}
