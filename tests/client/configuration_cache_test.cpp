#include <gtest/gtest.h>

#include "subscription/configuration_cache.hpp"

namespace
{
  TEST(ConfigurationCacheTest, FencesDelayedReadsAndRefundsReplacedValues)
  {
    cipple::client::ConfigurationCache cache{8};
    const cipple::entity::ConfigKey key{"a", "k"};
    ASSERT_TRUE(cache.store({"a", "k", {1, 1}, "1234"}));
    EXPECT_FALSE(cache.store({"a", "k", {2, 2}, "12345"}));
    EXPECT_EQ(cache.find(key)->value(), "1234");
    ASSERT_TRUE(cache.store({"a", "k", {4, std::nullopt}, std::nullopt}));
    ASSERT_TRUE(cache.store({"a", "k", {3, 3}, "old"}));
    EXPECT_FALSE(cache.find(key)->value());
    EXPECT_TRUE(cache.store({"a", "b", {4, 1}, ""}));
    cache.erase(key);
    EXPECT_EQ(cache.find(key), nullptr);
    EXPECT_TRUE(cache.store({"a", "b", {5, 5}, "1234"}));
  }
}
