#include <gtest/gtest.h>

#include <stdexcept>

#include "subscription/subscription.hpp"

namespace
{
  using cipple::client::Subscription;
  using cipple::entity::ConfigurationState;
  using cipple::entity::StateRevision;

  TEST(SubscriptionTest, AcceptsInitialAbsenceAndIgnoresAnOlderRelayAfterDeletion)
  {
    int calls{0};
    Subscription sub{[&](const ConfigurationState&) { ++calls; return true; }};
    EXPECT_FALSE(sub.accepted());
    EXPECT_TRUE(sub.accept({"app", "hp", {0, std::nullopt}, std::nullopt}));
    EXPECT_TRUE(sub.accept({"app", "hp", {3, 2}, ""}));
    EXPECT_TRUE(sub.accept({"app", "hp", {4, 2}, ""}));
    EXPECT_EQ(calls, 2);
    EXPECT_TRUE(sub.accept({"app", "hp", {7, std::nullopt}, std::nullopt}));
    EXPECT_TRUE(sub.accept({"app", "hp", {10, std::nullopt}, std::nullopt}));
    EXPECT_TRUE(sub.accept({"app", "hp", {9, 9}, "late"}));
    EXPECT_EQ(sub.accepted(), StateRevision(10, std::nullopt));
    EXPECT_EQ(calls, 3);
    EXPECT_TRUE(sub.accept({"app", "hp", {13, 12}, "new"}));
    EXPECT_EQ(calls, 4);
  }

  TEST(SubscriptionTest, OnlySuccessfulApplicationAdvancesTheAcknowledgement)
  {
    int calls{0};
    Subscription sub{[&](const ConfigurationState&)
    {
      if (++calls == 1)
      {
        throw std::runtime_error{"bad config"};
      }
      return calls >= 3;
    }};
    const ConfigurationState state{"app", "hp", {105, 101}, "100"};
    EXPECT_FALSE(sub.accept(state));
    EXPECT_FALSE(sub.accept(state));
    EXPECT_FALSE(sub.accepted());
    EXPECT_TRUE(sub.accept(state));
    EXPECT_TRUE(sub.accept(state));
    EXPECT_EQ(sub.accepted(), state.revision());
    EXPECT_EQ(calls, 3);
  }

  TEST(SubscriptionTest, RejectsContradictoryObservationsOfTheSamePrefix)
  {
    Subscription sub{[](const ConfigurationState&) { return true; }};
    ASSERT_TRUE(sub.accept({"app", "hp", {12, std::nullopt}, std::nullopt}));
    EXPECT_FALSE(sub.accept({"app", "hp", {12, 12}, "old"}));
    EXPECT_FALSE(sub.accept({"app", "hp", {19, 11}, "old"}));
    EXPECT_EQ(sub.accepted(), StateRevision(12, std::nullopt));
  }
}
