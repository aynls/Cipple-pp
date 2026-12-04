#include <gtest/gtest.h>
#include <sqlite3.h>

#include <array>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>

#include "storage/sqlite_storage.hpp"

namespace
{
  using cipple::Uuid;
  using cipple::entity::AtomicOperation;
  using cipple::entity::EntityMessage;
  using cipple::storage::MessageUnavailable;
  using cipple::storage::SqliteStorage;

  constexpr std::array<std::uint8_t, 32> kCommandHash{};

  EntityMessage update(const std::int64_t index)
  {
    return {Uuid::generate(), "app", "key", index, 0, EntityMessage::Update{"base"}};
  }

  EntityMessage increment(const Uuid& base, const std::int64_t index)
  {
    return {
      Uuid::generate(), "app", "key", index, 0,
      EntityMessage::IncrementalUpdate{base, AtomicOperation::kAddEntry, "+delta"}
    };
  }

  class SqliteStorageTest : public testing::Test
  {
  protected:
    void TearDown() override
    {
      std::error_code error;
      std::filesystem::remove(_path, error);
      EXPECT_FALSE(error) << error.message();
    }

    void execute_sql(const char* sql) const
    {
      const auto path{_path.u8string()};
      sqlite3* raw_db{nullptr};
      const auto open_status{
        sqlite3_open_v2(reinterpret_cast<const char*>(path.c_str()), &raw_db,
                        SQLITE_OPEN_READWRITE, nullptr)
      };
      const std::unique_ptr<sqlite3, decltype(&sqlite3_close)> db{raw_db, sqlite3_close};
      ASSERT_EQ(open_status, SQLITE_OK);
      ASSERT_EQ(sqlite3_exec(db.get(), sql, nullptr, nullptr, nullptr), SQLITE_OK) << sqlite3_errmsg(db.get());
    }

    const std::filesystem::path _path{
      std::filesystem::temp_directory_path() / ("cipple-storage-" + Uuid::generate().to_string() + ".db")
    };
  };

  TEST_F(SqliteStorageTest, RollsBackRaftMutationWhenCommitFails)
  {
    SqliteStorage writer{_path};
    SqliteStorage reader{_path};
    ASSERT_NO_FATAL_FAILURE(execute_sql(R"sql(
      CREATE TABLE test_commit_guard (
        missing_uuid BLOB REFERENCES message(uuid) DEFERRABLE INITIALLY DEFERRED
      );
      CREATE TRIGGER reject_at_commit AFTER UPDATE OF applied_index ON raft_state
      BEGIN
        INSERT INTO test_commit_guard VALUES (zeroblob(16));
      END;
    )sql"));

    const auto message{update(1)};
    ASSERT_THROW(writer.apply_raft_mutation(message, kCommandHash, 1), std::runtime_error);
    EXPECT_FALSE(reader.find_message(message.uuid()));
    EXPECT_TRUE(reader.journal_after("app", "key", 0, 1).empty());
    EXPECT_EQ(reader.raft_applied_index(), 0);
    EXPECT_EQ(reader.journal_watermark(), 0);

    ASSERT_NO_FATAL_FAILURE(execute_sql("DROP TRIGGER reject_at_commit"));
    const auto accepted{writer.apply_raft_mutation(message, kCommandHash, 1)};
    EXPECT_TRUE(accepted.success);
    EXPECT_TRUE(accepted.data_changed);
    EXPECT_EQ(reader.find_message(message.uuid()), message);
    const auto events{reader.journal_after("app", "key", 0, 2)};
    ASSERT_EQ(events.size(), 1);
    EXPECT_EQ(events.front().sequence, 1);
    EXPECT_EQ(events.front().message, message);
    EXPECT_EQ(reader.raft_applied_index(), 1);
    EXPECT_EQ(reader.journal_watermark(), 1);
  }

  TEST_F(SqliteStorageTest, KeepsFullBaseUntilItsLastIncrementLeavesTheJournal)
  {
    SqliteStorage storage{_path};
    const auto full{update(1)};
    const auto delta{increment(full.uuid(), 2)};
    ASSERT_TRUE(storage.apply_raft_mutation(full, kCommandHash, 1).data_changed);
    ASSERT_TRUE(storage.apply_raft_mutation(delta, kCommandHash, 2).data_changed);
    const auto first_trim{static_cast<std::int64_t>(SqliteStorage::kRaftRetainedEvents) + 1};
    for (std::int64_t index{3}; index <= first_trim; ++index)
    {
      ASSERT_TRUE(storage.apply_raft_mutation(update(index), kCommandHash, index).data_changed);
    }

    EXPECT_EQ(storage.journal_floor("app", "key"), 1);
    const auto replay{storage.journal_after("app", "key", 1, 1)};
    ASSERT_EQ(replay.size(), 1);
    EXPECT_EQ(replay.front().message, delta);
    EXPECT_EQ(storage.find_message(full.uuid()), full);

    const auto next{first_trim + 1};
    ASSERT_TRUE(storage.apply_raft_mutation(update(next), kCommandHash, next).data_changed);
    EXPECT_EQ(storage.journal_floor("app", "key"), 2);
    EXPECT_EQ(storage.find_message(full.uuid()), std::unexpected{MessageUnavailable::kRecycled});
    EXPECT_EQ(storage.find_message(delta.uuid()), std::unexpected{MessageUnavailable::kRecycled});
  }

  TEST_F(SqliteStorageTest, RejectsIncrementsWithoutARetainedFullBaseForTheSameKey)
  {
    SqliteStorage storage{_path};
    const EntityMessage other{Uuid::generate(), "app", "other", 1, 0, EntityMessage::Update{"other"}};
    const EntityMessage deletion{Uuid::generate(), "app", "key", 2, 0, EntityMessage::Delete{}};
    ASSERT_TRUE(storage.apply_raft_mutation(other, kCommandHash, 1).data_changed);
    ASSERT_TRUE(storage.apply_raft_mutation(deletion, kCommandHash, 2).data_changed);

    const std::array invalid_bases{other.uuid(), deletion.uuid(), Uuid::generate()};
    std::int64_t index{3};
    for (const auto& base : invalid_bases)
    {
      const auto delta{increment(base, index)};
      const auto rejected{storage.apply_raft_mutation(delta, kCommandHash, index)};
      EXPECT_FALSE(rejected.success);
      EXPECT_FALSE(rejected.data_changed);
      EXPECT_FALSE(storage.find_message(delta.uuid()));
      ++index;
    }

    const auto events{storage.journal_after("app", "key", 0, 2)};
    ASSERT_EQ(events.size(), 1);
    EXPECT_EQ(events.front().message, deletion);
    EXPECT_EQ(storage.raft_applied_index(), index - 1);
    EXPECT_EQ(storage.journal_watermark(), 2);
  }

  TEST_F(SqliteStorageTest, RejectsDatabaseWithMissingDeliveryIndex)
  {
    {
      const SqliteStorage storage{_path};
    }
    ASSERT_NO_FATAL_FAILURE(execute_sql("DROP INDEX delivery_log_topic"));
    EXPECT_THROW(static_cast<void>(SqliteStorage{_path}), std::runtime_error);
    ASSERT_NO_FATAL_FAILURE(execute_sql(
      "CREATE INDEX delivery_log_topic ON delivery_log(application_name, key, sequence)"));
    EXPECT_NO_THROW(static_cast<void>(SqliteStorage{_path}));
  }
}
