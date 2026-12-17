#include <gtest/gtest.h>
#include <sqlite3.h>

#include <array>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>

#include "protocol/frame_codec.hpp"
#include "storage/sqlite_storage.hpp"

namespace
{
  using cipple::Uuid;
  using cipple::entity::StateRevision;
  using cipple::entity::WriteCondition;
  using cipple::entity::WriteResult;
  using cipple::entity::WriteStatus;
  using cipple::storage::Mutation;
  using cipple::storage::SqliteStorage;

  constexpr std::array<std::uint8_t, 32> kCommandHash{};
  constexpr std::int64_t kNowMs{1'700'000'000'000};

  Mutation update(const std::string_view value = "base")
  {
    return {Uuid::generate_v7(kNowMs), "app", "key", value};
  }

  Mutation erase()
  {
    return {Uuid::generate_v7(kNowMs), "app", "key", std::nullopt};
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

    void execute_sql(const char* sql, std::int64_t* result = nullptr) const
    {
      const auto path{_path.u8string()};
      sqlite3* raw_db{nullptr};
      const auto open_status{
        sqlite3_open_v2(reinterpret_cast<const char*>(path.c_str()), &raw_db,
                        SQLITE_OPEN_READWRITE, nullptr)
      };
      const std::unique_ptr<sqlite3, decltype(&sqlite3_close)> db{raw_db, sqlite3_close};
      ASSERT_EQ(open_status, SQLITE_OK);
      const auto scalar{[](void* target, int, char** columns, char**)
      {
        if (target && columns[0])
        {
          *static_cast<std::int64_t*>(target) = std::stoll(columns[0]);
        }
        return 0;
      }};
      ASSERT_EQ(sqlite3_exec(db.get(), sql, scalar, result, nullptr), SQLITE_OK) << sqlite3_errmsg(db.get());
    }

    std::int64_t count(const char* sql) const
    {
      std::int64_t result{-1};
      execute_sql(sql, &result);
      return result;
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
        missing_uuid BLOB REFERENCES request_result(uuid) DEFERRABLE INITIALLY DEFERRED
      );
      CREATE TRIGGER reject_at_commit AFTER UPDATE OF applied_index ON raft_state
      BEGIN
        INSERT INTO test_commit_guard VALUES (zeroblob(16));
      END;
    )sql"));

    const auto mutation{update()};
    ASSERT_THROW(writer.apply_raft_mutation(mutation, kCommandHash, {1, kNowMs}), std::runtime_error);
    EXPECT_FALSE(reader.read_state("app", "key").value());
    EXPECT_EQ(reader.raft_applied_index(), 0);
    EXPECT_EQ(count("SELECT applied_time_ms FROM raft_state"), 0);
    EXPECT_EQ(count("SELECT COUNT(*) FROM request_result"), 0);

    ASSERT_NO_FATAL_FAILURE(execute_sql("DROP TRIGGER reject_at_commit"));
    const auto accepted{writer.apply_raft_mutation(mutation, kCommandHash, {1, kNowMs})};
    EXPECT_TRUE(accepted.result.success());
    EXPECT_TRUE(accepted.data_changed);
    EXPECT_EQ(reader.read_state("app", "key").value(), "base");
    EXPECT_EQ(reader.raft_applied_index(), 1);
    EXPECT_EQ(count("SELECT COUNT(*) FROM request_result"), 1);
  }

  TEST_F(SqliteStorageTest, ReplicatedTimeNeverRegressesAcrossRestartsOrLeaderChanges)
  {
    {
      SqliteStorage storage{_path};
      ASSERT_TRUE(storage.apply_raft_mutation(update(), kCommandHash, {2, kNowMs}).result.success());
      storage.apply_raft_get("app", "key", {4, kNowMs + 1000});
      storage.apply_raft_progress(5);
    }
    SqliteStorage reopened{_path};
    ASSERT_TRUE(reopened.apply_raft_mutation(update(), kCommandHash, {6, kNowMs - 1000}).result.success());
    EXPECT_EQ(count("SELECT applied_time_ms FROM raft_state"), kNowMs + 1000);
    EXPECT_THROW(reopened.apply_raft_mutation(update(), kCommandHash, {7, -1}), std::invalid_argument);
    EXPECT_EQ(reopened.raft_applied_index(), 6);
    EXPECT_EQ(count("SELECT applied_time_ms FROM raft_state"), kNowMs + 1000);
  }

  TEST_F(SqliteStorageTest, ObservesPresenceAndAbsenceAtTheAppliedPrefix)
  {
    SqliteStorage writer{_path};
    SqliteStorage reader{_path};
    EXPECT_EQ(reader.read_state("app", "key").revision(), StateRevision(0, std::nullopt));
    ASSERT_TRUE(writer.apply_raft_mutation(update(), kCommandHash, {4, kNowMs}).result.success());
    const auto read{writer.apply_raft_get("app", "key", {9, kNowMs})};
    EXPECT_EQ(read.revision(), StateRevision(9, 4));
    EXPECT_EQ(read.value(), "base");
    EXPECT_EQ(reader.read_state("app", "key"), read);
    ASSERT_TRUE(writer.apply_raft_mutation(erase(), kCommandHash, {10, kNowMs}).data_changed);
    writer.apply_raft_progress(15);
    const auto missing{reader.read_state("app", "key")};
    EXPECT_FALSE(missing.value());
    EXPECT_EQ(missing.revision(), StateRevision(15, std::nullopt));
    EXPECT_THROW(writer.apply_raft_mutation(update(), kCommandHash, {15, kNowMs}), std::runtime_error);
    EXPECT_THROW(writer.apply_raft_progress(14), std::runtime_error);
    EXPECT_EQ(reader.read_state("app", "key"), missing);
  }

  TEST_F(SqliteStorageTest, OverwritesInPlaceAndDeletesWithoutLeavingKeys)
  {
    SqliteStorage storage{_path};
    const auto first{update()};
    ASSERT_TRUE(storage.apply_raft_mutation(first, kCommandHash, {1, kNowMs}).data_changed);
    for (std::int64_t index{2}; index <= 150; ++index)
    {
      ASSERT_TRUE(storage.apply_raft_mutation(update(std::to_string(index)), kCommandHash, {index, kNowMs}).data_changed);
    }
    EXPECT_EQ(count("SELECT COUNT(*) FROM configuration"), 1);
    const auto last{storage.read_state("app", "key")};
    EXPECT_EQ(last.value(), "150");
    EXPECT_EQ(last.revision(), StateRevision(150, 150));
    ASSERT_TRUE(storage.apply_raft_mutation(erase(), kCommandHash, {151, kNowMs}).data_changed);
    const auto repeated{storage.apply_raft_mutation(erase(), kCommandHash, {152, kNowMs})};
    EXPECT_TRUE(repeated.result.success());
    EXPECT_FALSE(repeated.data_changed);
    const auto retry{storage.apply_raft_mutation(first, kCommandHash, {153, kNowMs})};
    EXPECT_TRUE(retry.result.success());
    EXPECT_FALSE(retry.data_changed);
    EXPECT_EQ(storage.read_state("app", "key").revision(), StateRevision(153, std::nullopt));
    EXPECT_EQ(count("SELECT COUNT(*) FROM configuration"), 0);
    EXPECT_EQ(count("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND "
                    "name NOT IN ('configuration', 'request_result', 'raft_state')"), 0);
  }

  TEST_F(SqliteStorageTest, KeepsBinaryKeysDistinctAndEmptyValuesPresent)
  {
    using namespace std::string_view_literals;
    SqliteStorage storage{_path};
    const Mutation a{Uuid::generate_v7(kNowMs), "a\0b"sv, "k\0x"sv, "v\0z"sv};
    const Mutation b{Uuid::generate_v7(kNowMs), "a\0b"sv, "k"sv, ""sv};
    ASSERT_TRUE(storage.apply_raft_mutation(a, kCommandHash, {1, kNowMs}).result.success());
    ASSERT_TRUE(storage.apply_raft_mutation(b, kCommandHash, {2, kNowMs}).result.success());
    EXPECT_EQ(storage.read_state(a.application_name, a.key).value(), "v\0z"sv);
    EXPECT_EQ(storage.read_state(b.application_name, b.key).value(), ""sv);
    EXPECT_FALSE(storage.read_state("a", "k").value());
  }

  TEST_F(SqliteStorageTest, RejectsValuesThatCouldNotBeReadBack)
  {
    SqliteStorage storage{_path};
    ASSERT_TRUE(storage.apply_raft_mutation(update(), kCommandHash, {1, kNowMs}).result.success());
    const std::string too_large(cipple::tcp::kDefaultMaxFrameLength, 'x');
    const auto oversize{update(too_large)};
    EXPECT_FALSE(storage.apply_raft_mutation(oversize, kCommandHash, {2, kNowMs}).result.success());
    EXPECT_FALSE(storage.apply_raft_mutation(oversize, kCommandHash, {3, kNowMs}).result.success());
    const auto current{storage.read_state("app", "key")};
    EXPECT_EQ(current.revision(), StateRevision(3, 1));
    EXPECT_EQ(current.value(), "base");
  }

  TEST_F(SqliteStorageTest, ChecksTheCurrentModificationAndReplaysBothOutcomes)
  {
    const Mutation create{Uuid::generate_v7(kNowMs), "app", "key", "v1", WriteCondition::if_absent()};
    const Mutation competing{Uuid::generate_v7(kNowMs), "app", "key", "v2", WriteCondition::if_absent()};
    const Mutation remove{Uuid::generate_v7(kNowMs), "app", "key", std::nullopt, WriteCondition::if_revision(2)};
    const WriteResult conflict{WriteStatus::kVersionConflict};
    {
      SqliteStorage storage{_path};
      EXPECT_EQ(storage.apply_raft_mutation(create, kCommandHash, {2, kNowMs}).result, WriteResult(WriteStatus::kApplied, 2));
      EXPECT_EQ(storage.apply_raft_mutation(competing, kCommandHash, {3, kNowMs}).result, conflict);
      const auto read{storage.apply_raft_get("app", "key", {4, kNowMs})};
      EXPECT_EQ(read.revision(), StateRevision(4, 2));
      const Mutation wrong{Uuid::generate_v7(kNowMs), "app", "key", "bad", WriteCondition::if_revision(4)};
      EXPECT_EQ(storage.apply_raft_mutation(wrong, kCommandHash, {5, kNowMs}).result, conflict);
      EXPECT_EQ(storage.apply_raft_mutation(remove, kCommandHash, {6, kNowMs}).result, WriteResult(WriteStatus::kApplied, 6));
    }
    SqliteStorage storage{_path};
    EXPECT_EQ(storage.apply_raft_mutation(create, kCommandHash, {7, kNowMs}).result, WriteResult(WriteStatus::kApplied, 2));
    EXPECT_EQ(storage.apply_raft_mutation(competing, kCommandHash, {8, kNowMs}).result, conflict);
    EXPECT_FALSE(storage.read_state("app", "key").value());
    const Mutation recreate{Uuid::generate_v7(kNowMs), "app", "key", "v1", WriteCondition::if_absent()};
    EXPECT_EQ(storage.apply_raft_mutation(recreate, kCommandHash, {9, kNowMs}).result, WriteResult(WriteStatus::kApplied, 9));
    const Mutation stale{Uuid::generate_v7(kNowMs), "app", "key", std::nullopt, WriteCondition::if_revision(2)};
    EXPECT_EQ(storage.apply_raft_mutation(stale, kCommandHash, {10, kNowMs}).result, conflict);
    EXPECT_EQ(storage.apply_raft_mutation(remove, kCommandHash, {11, kNowMs}).result, WriteResult(WriteStatus::kApplied, 6));
    auto another_hash{kCommandHash};
    another_hash[0] = 1;
    EXPECT_EQ(storage.apply_raft_mutation(remove, another_hash, {12, kNowMs}).result.status(), WriteStatus::kRequestConflict);
    EXPECT_EQ(storage.read_state("app", "key").revision(), StateRevision(12, 9));
  }

  TEST_F(SqliteStorageTest, RetryDoesNotRenewTheOriginalDeadline)
  {
    SqliteStorage storage{_path};
    const auto first{update("old")};
    const auto original{storage.apply_raft_mutation(first, kCommandHash, {1, kNowMs})};
    ASSERT_TRUE(original.data_changed);
    const auto replacement{update("new")};
    ASSERT_TRUE(storage.apply_raft_mutation(replacement, kCommandHash, {2, kNowMs + 1}).data_changed);
    constexpr auto deadline{kNowMs + cipple::entity::kWriteLifetimeMs};
    const auto retry{storage.apply_raft_mutation(first, kCommandHash, {3, deadline - 1})};
    EXPECT_EQ(retry.result, original.result);
    EXPECT_FALSE(retry.data_changed);

    const auto late{storage.apply_raft_mutation(first, kCommandHash, {4, deadline})};
    EXPECT_EQ(late.result.status(), WriteStatus::kExpired);
    EXPECT_FALSE(late.result.revision());
    EXPECT_FALSE(late.data_changed);
    const auto state{storage.read_state("app", "key")};
    EXPECT_EQ(state.value(), "new");
    EXPECT_EQ(state.revision(), StateRevision(4, 2));
  }

  TEST_F(SqliteStorageTest, RejectsExpiredAndUnboundedRequestsWithoutCreatingResults)
  {
    SqliteStorage storage{_path};
    const Mutation invalid{Uuid::generate(), "app", "key", "old protocol"};
    const auto lead{cipple::entity::kMaxWriteClockLeadMs};
    const Mutation future{Uuid::generate_v7(kNowMs + lead + 1), "app", "key", "invalid"};
    const Mutation late{Uuid::generate_v7(kNowMs - cipple::entity::kWriteLifetimeMs), "app", "key", "late"};
    const WriteResult invalid_time{WriteStatus::kInvalidTimestamp};
    EXPECT_EQ(storage.apply_raft_mutation(invalid, kCommandHash, {1, kNowMs}).result, invalid_time);
    EXPECT_EQ(storage.apply_raft_mutation(future, kCommandHash, {2, kNowMs}).result, invalid_time);
    EXPECT_EQ(storage.apply_raft_mutation(late, kCommandHash, {3, kNowMs}).result.status(), WriteStatus::kExpired);
    EXPECT_EQ(count("SELECT COUNT(*) FROM request_result"), 0);
    EXPECT_EQ(storage.read_state("app", "key").revision(), StateRevision(3, std::nullopt));
    const Mutation allowed{Uuid::generate_v7(kNowMs + lead), "app", "key", "allowed"};
    EXPECT_TRUE(storage.apply_raft_mutation(allowed, kCommandHash, {4, kNowMs}).data_changed);
    EXPECT_EQ(count("SELECT COUNT(*) FROM request_result"), 1);
  }

  TEST_F(SqliteStorageTest, ExpiredDeleteCannotRemoveARecreatedKeyEvenWhenTheLeaderClockRegresses)
  {
    const auto deletion{erase()};
    constexpr auto deadline{kNowMs + cipple::entity::kWriteLifetimeMs};
    {
      SqliteStorage storage{_path};
      ASSERT_TRUE(storage.apply_raft_mutation(update(), kCommandHash, {1, kNowMs}).data_changed);
      ASSERT_TRUE(storage.apply_raft_mutation(deletion, kCommandHash, {2, kNowMs}).data_changed);
      const Mutation fresh{Uuid::generate_v7(deadline), "app", "key", "recreated"};
      ASSERT_TRUE(storage.apply_raft_mutation(fresh, kCommandHash, {3, deadline}).data_changed);
    }

    SqliteStorage reopened{_path};
    const auto replay{reopened.apply_raft_mutation(deletion, kCommandHash, {4, kNowMs + 1})};
    EXPECT_EQ(replay.result.status(), WriteStatus::kExpired);
    EXPECT_FALSE(replay.data_changed);
    const auto current{reopened.read_state("app", "key")};
    EXPECT_EQ(current.value(), "recreated");
    EXPECT_EQ(current.revision(), StateRevision(4, 3));
  }

  TEST_F(SqliteStorageTest, RejectsDatabaseWithMissingModificationRevision)
  {
    {
      const SqliteStorage storage{_path};
    }
    ASSERT_NO_FATAL_FAILURE(execute_sql("ALTER TABLE configuration RENAME COLUMN modification_revision TO unknown"));
    EXPECT_THROW(static_cast<void>(SqliteStorage{_path}), std::runtime_error);
  }
}
