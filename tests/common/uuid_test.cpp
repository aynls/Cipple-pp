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
