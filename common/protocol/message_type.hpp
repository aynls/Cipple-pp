#pragma once
#include <cstdint>

namespace cipple::message
{
  // 消息类型与字段见 doc/behavior.md。
  enum class MessageType : std::uint8_t
  {
    kHeartbeatRequest = 0,
    kHeartbeatResponse = 1,
    kDeleteRequest = 4,
    kDeleteResponse = 5,
    kGetRequest = 6,
    kGetResponse = 7,
    kPutRequest = 8,
    kPutResponse = 9,
    kSubscribeRequest = 10,
    kSubscribeResponse = 11,
    kUnsubscribeRequest = 12,
    kUnsubscribeResponse = 13,
    kDispatchRequest = 16,
    kDispatchResponse = 17,
    kRetryResponse = 18,
    kWrongShardResponse = 20,
    kRelayAdvertise = 21,
    kRelayRoute = 22,
    kRelayStatus = 23,
    kRelayHello = 24,
    kRelayDispatch = 25,
    kJoinRequest = 26,
    kJoinResponse = 27,
    kMemberAdmission = 28,
    kMemberHello = 29,
    kMemberWelcome = 30,
    kCaptainStatus = 31,
  };

  std::uint8_t to_byte(MessageType type) noexcept;
}
