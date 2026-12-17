#include <gtest/gtest.h>

#include <stdexcept>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"
#include "entity/configuration_state.hpp"

namespace
{
  using cipple::entity::ConfigurationState;
  using cipple::entity::StateRevision;
  using cipple::tcp::BufferReader;
  using cipple::tcp::BufferWriter;

  TEST(ConfigurationStateTest, DistinguishesKnownAbsenceFromEmptyAndBinaryValues)
  {
    for (const auto& state : {
      ConfigurationState{"app", "key", {0, std::nullopt}, std::nullopt},
      ConfigurationState{"app", "key", {42, std::nullopt}, std::nullopt},
      ConfigurationState{"app", "key", {42, 31}, ""},
      ConfigurationState{"app", "key", {42, 42}, std::string{"a\0b", 3}},
    })
    {
      BufferWriter writer;
      state.encode(writer);
      BufferReader reader{writer.bytes()};
      EXPECT_EQ(ConfigurationState::decode(reader), state);
      EXPECT_EQ(reader.remaining(), 0U);
    }
  }

  TEST(ConfigurationStateTest, RejectsImpossibleRevisionsAndInconsistentValues)
  {
    EXPECT_THROW(StateRevision(-1, std::nullopt), std::invalid_argument);
    EXPECT_THROW(StateRevision(1, 0), std::invalid_argument);
    EXPECT_THROW(StateRevision(2, 3), std::invalid_argument);
    EXPECT_THROW(ConfigurationState("a", "k", {4, 2}, std::nullopt), std::invalid_argument);
    EXPECT_THROW(ConfigurationState("a", "k", {4, std::nullopt}, ""), std::invalid_argument);
    BufferWriter invalid;
    invalid.write_i64(4);
    invalid.write_i64(-1);
    BufferReader reader{invalid.bytes()};
    EXPECT_THROW(StateRevision::decode(reader), std::invalid_argument);
  }
}
