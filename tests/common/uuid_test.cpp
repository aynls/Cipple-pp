#include <gtest/gtest.h>

#include <cstdint>
#include <stdexcept>

#include "uuid.hpp"

namespace
{
  using cipple::Uuid;

  TEST(UuidTest, VersionSevenPreservesUnixMillisecondsAcrossSerialization)
  {
    constexpr std::int64_t time{0x0123456789AB};
    const auto id{Uuid::generate_v7(time)};
    EXPECT_TRUE(id.to_string().starts_with("01234567-89ab-7"));
    EXPECT_EQ(id.bytes()[8] & 0xC0, 0x80);
    EXPECT_EQ(id.timestamp_ms(), time);
    EXPECT_EQ(Uuid::from_bytes(id.bytes()), id);
    EXPECT_EQ(Uuid::parse(id.to_string()), id);
    EXPECT_NE(id, Uuid::generate_v7(time));
    EXPECT_TRUE(Uuid::generate_v7().timestamp_ms());
  }

  TEST(UuidTest, InclusiveBoundCoversEveryRandomTailInOneMillisecond)
  {
    constexpr std::int64_t time{0x01234567FFFF};
    const auto bound{Uuid::last_v7_at_or_before(time)};
    ASSERT_TRUE(bound);
    EXPECT_EQ(bound->to_string(), "01234567-ffff-7fff-bfff-ffffffffffff");
    EXPECT_EQ(bound->timestamp_ms(), time);
    EXPECT_LE(Uuid::generate_v7(time), *bound);
    EXPECT_GT(Uuid::generate_v7(time + 1), *bound);
    EXPECT_FALSE(Uuid::last_v7_at_or_before(-1));
    constexpr auto boundary{std::int64_t{1} << 48};
    EXPECT_EQ(Uuid::last_v7_at_or_before(boundary), Uuid::last_v7_at_or_before(boundary - 1));
  }

  TEST(UuidTest, AcceptsOnlyValidVersionSevenTimestamps)
  {
    EXPECT_FALSE(Uuid::generate().timestamp_ms());
    const auto invalid_variant{Uuid::parse("01234567-89ab-7000-c000-000000000000")};
    ASSERT_TRUE(invalid_variant);
    EXPECT_FALSE(invalid_variant->timestamp_ms());
    constexpr auto boundary{std::int64_t{1} << 48};
    EXPECT_EQ(Uuid::generate_v7(0).timestamp_ms(), 0);
    EXPECT_EQ(Uuid::generate_v7(boundary - 1).timestamp_ms(), boundary - 1);
    EXPECT_THROW(Uuid::generate_v7(-1), std::invalid_argument);
    EXPECT_THROW(Uuid::generate_v7(boundary), std::invalid_argument);
  }
}
