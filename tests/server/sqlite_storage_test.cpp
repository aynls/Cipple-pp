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
  using cipple::entity::EntityMessage;
  using cipple::storage::MessageUnavailable;
  using cipple::storage::SqliteStorage;

  constexpr std::array<std::uint8_t, 32> kCommandHash{};

  EntityMessage update(const std::int64_t index)
  {
    return {Uuid::generate(), "app", "key", index, EntityMessage::Update{"base"}};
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

  TEST_F(SqliteStorageTest, ObservesPresenceAndAbsenceAtTheAppliedPrefix)
  {
    SqliteStorage writer{_path};
    SqliteStorage reader{_path};
    EXPECT_EQ(reader.read_state("app", "key").revision(), cipple::entity::StateRevision(0, std::nullopt));
    ASSERT_TRUE(writer.apply_raft_mutation(update(4), kCommandHash, 4).success);
    const auto read{writer.apply_raft_get("app", "key", 9)};
    EXPECT_EQ(read.revision(), cipple::entity::StateRevision(9, 4));
    EXPECT_EQ(read.value(), "base");
    EXPECT_EQ(reader.read_state("app", "key"), read);
    const EntityMessage deletion{Uuid::generate(), "app", "key", 10, EntityMessage::Delete{}};
    ASSERT_TRUE(writer.apply_raft_mutation(deletion, kCommandHash, 10).success);
    writer.apply_raft_progress(15);
    const auto missing{reader.read_state("app", "key")};
    EXPECT_FALSE(missing.value());
    EXPECT_EQ(missing.revision(), cipple::entity::StateRevision(15, std::nullopt));
  }

  TEST_F(SqliteStorageTest, TrimsOverwrittenValues)
  {
    SqliteStorage storage{_path};
    const auto first{update(1)};
    ASSERT_TRUE(storage.apply_raft_mutation(first, kCommandHash, 1).data_changed);
    const auto last{static_cast<std::int64_t>(SqliteStorage::kRaftRetainedEvents) + 1};
    for (std::int64_t index{2}; index <= last; ++index)
    {
      ASSERT_TRUE(storage.apply_raft_mutation(update(index), kCommandHash, index).data_changed);
    }
    EXPECT_EQ(storage.journal_floor("app", "key"), 1);
    EXPECT_EQ(storage.find_message(first.uuid()), std::unexpected{MessageUnavailable::kRecycled});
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
