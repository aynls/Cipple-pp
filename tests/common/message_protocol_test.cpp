#include <gtest/gtest.h>

#include <algorithm>
#include <stdexcept>
#include <string>

#include "entity/configuration_state.hpp"
#include "entity/configuration_write.hpp"
#include "protocol/configuration/delete_request.hpp"
#include "protocol/configuration/delete_response.hpp"
#include "protocol/configuration/put_request.hpp"
#include "protocol/configuration/put_response.hpp"
#include "protocol/subscription/subscribe_request.hpp"
#include "protocol/subscription/subscribe_response.hpp"
#include "protocol/frame_codec.hpp"
#include "protocol/cluster/not_leader_response.hpp"
#include "protocol/message.hpp"
#include "protocol/message_type.hpp"
#include "binary/buffer_writer.hpp"
#include "protocol/message_decoder.hpp"
#include "protocol/membership/messages.hpp"
#include "protocol/subscription/dispatch_request.hpp"

namespace
{
  using cipple::Uuid;
  using cipple::entity::ConfigurationState;
  using cipple::entity::StateRevision;
  using cipple::entity::WriteCondition;
  using cipple::entity::WriteResult;
  using cipple::entity::WriteStatus;
  using cipple::message::DeleteRequest;
  using cipple::message::DeleteResponse;
  using cipple::message::DispatchRequest;
  using cipple::message::PutRequest;
  using cipple::message::PutResponse;
  using cipple::message::MessageType;
  using cipple::message::to_byte;
  using cipple::tcp::BufferWriter;
  using cipple::tcp::decode_message;

  BufferWriter message_body(const MessageType type)
  {
    BufferWriter body;
    body.write_u8(to_byte(type));
    body.write_bytes(Uuid::generate().bytes());
    return body;
  }

  TEST(MessageProtocolTest, ChecksTheExactBodyLimitBeforeEncodingAFrame)
  {
    const PutRequest put{Uuid::generate_v7(), "app", "key", std::string(64 << 10, '\0'),
                         WriteCondition::if_revision(42)};
    BufferWriter reference;
    put.encode(reference);
    EXPECT_EQ(put.encoded_size(), reference.size());
    EXPECT_EQ(cipple::tcp::encode_body(put), reference.bytes());
    EXPECT_THROW(cipple::tcp::encode_frame(put, reference.size() - 1), std::length_error);
    const auto frame{cipple::tcp::encode_frame(put, reference.size())};
    ASSERT_EQ(frame.size(), reference.size() + cipple::tcp::kFrameLengthPrefixSize);
    const auto view{cipple::tcp::try_decode_frame(frame, reference.size())};
    ASSERT_TRUE(view);
    EXPECT_TRUE(std::ranges::equal(view->body, reference.bytes()));
  }

  TEST(MessageProtocolTest, PreservesWriteConditionsAndOriginalCommitRevisions)
  {
    const auto round_trip{[](const auto& message)
    {
      BufferWriter body;
      message.encode(body);
      return decode_message(body.bytes());
    }};
    const auto id{Uuid::generate_v7()};
    for (const auto condition : {WriteCondition{}, WriteCondition::if_absent(), WriteCondition::if_revision(42)})
    {
      const auto put{round_trip(PutRequest{id, "a", "k", "", condition})};
      EXPECT_EQ(dynamic_cast<const PutRequest&>(*put).condition(), condition);
      const auto erase{round_trip(DeleteRequest{id, "a", "k", condition})};
      EXPECT_EQ(dynamic_cast<const DeleteRequest&>(*erase).condition(), condition);
    }
    for (const auto result : {WriteResult{}, WriteResult{WriteStatus::kApplied, 42},
                              WriteResult{WriteStatus::kVersionConflict}, WriteResult{WriteStatus::kRequestConflict},
                              WriteResult{WriteStatus::kExpired}, WriteResult{WriteStatus::kInvalidTimestamp},
                              WriteResult{WriteStatus::kCapacityExceeded}})
    {
      const auto put{round_trip(PutResponse{id, result})};
      EXPECT_EQ(dynamic_cast<const PutResponse&>(*put).result(), result);
      const auto erase{round_trip(DeleteResponse{id, result})};
      EXPECT_EQ(dynamic_cast<const DeleteResponse&>(*erase).result(), result);
    }
  }

  TEST(MessageProtocolTest, RejectsInvalidWriteConditionsAndResults)
  {
    EXPECT_THROW(WriteCondition::if_revision(0), std::invalid_argument);
    EXPECT_THROW(WriteCondition::if_revision(-1), std::invalid_argument);
    auto body{message_body(MessageType::kDeleteRequest)};
    body.write_string("a");
    body.write_string("k");
    body.write_i64(-2);
    EXPECT_THROW(decode_message(body.bytes()), std::invalid_argument);
    for (const auto [status, revision] : {std::pair{1, 0}, {1, -1}, {2, 4}, {4, 1}, {5, 1}, {6, 1}, {7, 0}})
    {
      auto result{message_body(MessageType::kPutResponse)};
      result.write_u8(static_cast<std::uint8_t>(status));
      result.write_i64(revision);
      EXPECT_THROW(decode_message(result.bytes()), std::invalid_argument);
    }
  }

  TEST(MessageProtocolTest, DistinguishesSubscriptionRefusalsAndRejectsUnknownCodes)
  {
    using cipple::message::SubscribeResponse;
    using cipple::message::SubscribeStatus;
    const auto id{Uuid::generate()};
    for (const auto status : {SubscribeStatus::kAccepted, SubscribeStatus::kConnectionLimit,
                              SubscribeStatus::kServerBusy, SubscribeStatus::kKeyTooLong})
    {
      BufferWriter body;
      SubscribeResponse{id, status}.encode(body);
      ASSERT_EQ(body.size(), 18);
      EXPECT_EQ(body.bytes().back(), static_cast<std::uint8_t>(status));
      const auto decoded{decode_message(body.bytes())};
      EXPECT_EQ(decoded->uuid(), id);
      EXPECT_EQ(dynamic_cast<const SubscribeResponse&>(*decoded).status(), status);
    }
    for (const auto code : {0, 5, 255})
    {
      auto body{message_body(MessageType::kSubscribeResponse)};
      body.write_u8(static_cast<std::uint8_t>(code));
      EXPECT_THROW(decode_message(body.bytes()), std::invalid_argument);
    }
  }

  TEST(MessageProtocolTest, RejectsTrailingSubscriptionFields)
  {
    for (const auto type : {MessageType::kSubscribeRequest, MessageType::kUnsubscribeRequest})
    {
      SCOPED_TRACE(to_byte(type));
      auto body{message_body(type)};
      body.write_string("app");
      body.write_string("key");
      if (type == MessageType::kSubscribeRequest)
      {
        body.write_i64(-1);
        body.write_i64(0);
      }
      body.write_u8(0);
      EXPECT_THROW(decode_message(body.bytes()), std::invalid_argument);
    }
  }

  TEST(MessageProtocolTest, DistinguishesInitialSubscriptionFromKnownAbsence)
  {
    using cipple::message::SubscribeRequest;
    for (const auto& known : {std::optional<StateRevision>{}, std::optional{StateRevision{0, std::nullopt}},
                              std::optional{StateRevision{99, 42}}})
    {
      const SubscribeRequest request{Uuid::generate(), "app", "key", known};
      BufferWriter body;
      request.encode(body);
      const auto message{decode_message(body.bytes())};
      const auto* decoded{dynamic_cast<const SubscribeRequest*>(message.get())};
      ASSERT_NE(decoded, nullptr);
      EXPECT_EQ(decoded->known(), known);
    }
    auto invalid{message_body(MessageType::kSubscribeRequest)};
    invalid.write_string("app");
    invalid.write_string("key");
    invalid.write_i64(-1);
    invalid.write_i64(2);
    EXPECT_THROW(decode_message(invalid.bytes()), std::invalid_argument);
  }

  TEST(MessageProtocolTest, RequiresAValueForPresentDispatch)
  {
    auto body{message_body(MessageType::kDispatchRequest)};
    body.write_string("app");
    body.write_string("key");
    StateRevision{3, 2}.encode(body);
    EXPECT_THROW(decode_message(body.bytes()), std::out_of_range);
  }

  TEST(MessageProtocolTest, RejectsUnknownMessageType)
  {
    for (const auto type : {2, 3, 14, 15, 21, 255})
    {
      const auto body{message_body(static_cast<MessageType>(type))};
      EXPECT_THROW(decode_message(body.bytes()), std::invalid_argument);
    }
  }

  TEST(MessageProtocolTest, LeaderHintRequiresPositiveMemberAndTerm)
  {
    auto body{message_body(MessageType::kNotLeaderResponse)};
    body.write_u32(7);
    EXPECT_THROW(decode_message(body.bytes()), std::invalid_argument);
    body.write_u64(1ull << 40);
    const auto decoded{decode_message(body.bytes())};
    const auto* hint{dynamic_cast<const cipple::message::NotLeaderResponse*>(decoded.get())};
    ASSERT_NE(hint, nullptr);
    EXPECT_EQ(hint->leader_id(), 7);
    EXPECT_EQ(hint->term(), 1ull << 40);
    EXPECT_THROW(cipple::message::NotLeaderResponse(Uuid::generate(), 0, 1), std::invalid_argument);
  }

  TEST(MessageProtocolTest, ValidatesMembershipCapacity)
  {
    const cipple::message::JoinRequest join{Uuid::generate(), 1234, 16, true};
    BufferWriter body;
    join.encode(body);
    const auto decoded{decode_message(body.bytes())};
    const auto* request{dynamic_cast<const cipple::message::JoinRequest*>(decoded.get())};
    ASSERT_NE(request, nullptr);
    EXPECT_EQ(request->port(), 1234);
    EXPECT_EQ(request->slots(), 16);
    EXPECT_TRUE(request->resume());

    auto invalid{message_body(MessageType::kJoinRequest)};
    invalid.write_u32(1234);
    invalid.write_u32(65);
    invalid.write_bool(false);
    EXPECT_THROW(decode_message(invalid.bytes()), std::invalid_argument);
  }
}
