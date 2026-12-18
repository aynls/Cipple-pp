#include <gtest/gtest.h>
#include <sqlite3.h>

#include <array>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <stop_token>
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
  using cipple::storage::ConfigurationLimits;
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
      std::filesystem::remove(_image, error);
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
      const auto read_integer{[](void* target, int, char** columns, char**)
      {
        if (target && columns[0])
        {
          *static_cast<std::int64_t*>(target) = std::stoll(columns[0]);
        }
        return 0;
      }};
      ASSERT_EQ(sqlite3_exec(db.get(), sql, read_integer, result, nullptr), SQLITE_OK) << sqlite3_errmsg(db.get());
    }

    std::int64_t scalar(const char* sql) const
    {
      std::int64_t result{-1};
      execute_sql(sql, &result);
      return result;
    }

    const std::filesystem::path _path{
      std::filesystem::temp_directory_path() / ("cipple-storage-" + Uuid::generate().to_string() + ".db")
    };
    const std::filesystem::path _image{_path.string() + ".export"};
  };

  TEST_F(SqliteStorageTest, ChargesOnlyLiveKeysAndBytesAndReplaysCapacityRefusals)
  {
    const ConfigurationLimits limits{2, 10};
    const WriteResult full{WriteStatus::kCapacityExceeded};
    const auto growth{update("12345")};
    const Mutation extra{Uuid::generate_v7(kNowMs), "", "", ""};
    {
      SqliteStorage writer{_path, limits};
      ASSERT_TRUE(writer.apply_raft_mutation(update("1234"), kCommandHash, {1, kNowMs}).data_changed);
      EXPECT_EQ(scalar("SELECT configuration_bytes FROM raft_state"), 10);
      const auto refused{writer.apply_raft_mutation(growth, kCommandHash, {2, kNowMs})};
      EXPECT_FALSE(refused.data_changed);
      EXPECT_EQ(refused.result, full);
      EXPECT_EQ(writer.read_state("app", "key").value(), "1234");

      auto conflict{update("12345")};
      conflict.condition = WriteCondition::if_absent();
      EXPECT_EQ(writer.apply_raft_mutation(conflict, kCommandHash, {3, kNowMs}).result.status(),
                WriteStatus::kVersionConflict);
      ASSERT_TRUE(writer.apply_raft_mutation(update(""), kCommandHash, {4, kNowMs}).data_changed);
      const Mutation binary{Uuid::generate_v7(kNowMs), std::string_view{"a\0", 2}, "b", std::string_view{"\0", 1}};
      ASSERT_TRUE(writer.apply_raft_mutation(binary, kCommandHash, {5, kNowMs}).data_changed);
      EXPECT_EQ(scalar("SELECT configuration_bytes FROM raft_state"), 10);
      EXPECT_EQ(writer.apply_raft_mutation(extra, kCommandHash, {6, kNowMs}).result, full);
      ASSERT_TRUE(writer.apply_raft_mutation(erase(), kCommandHash, {7, kNowMs}).data_changed);
      EXPECT_FALSE(writer.apply_raft_mutation(erase(), kCommandHash, {8, kNowMs}).data_changed);
      EXPECT_EQ(scalar("SELECT configuration_count FROM raft_state"), 1);
      EXPECT_EQ(scalar("SELECT configuration_bytes FROM raft_state"), 4);
    }
    SqliteStorage reopened{_path, limits};
    const auto retry{reopened.apply_raft_mutation(extra, kCommandHash, {9, kNowMs})};
    EXPECT_EQ(retry.result, full);
    EXPECT_FALSE(retry.data_changed);
    EXPECT_TRUE(reopened.apply_raft_mutation(update(""), kCommandHash, {10, kNowMs}).data_changed);
    EXPECT_EQ(scalar("SELECT configuration_bytes FROM raft_state"), 10);
    EXPECT_EQ(scalar("SELECT configuration_count FROM raft_state"), 2);
  }

  TEST_F(SqliteStorageTest, ChecksCapacityRulesAndTotalsOnOpenAndBeforeSnapshotReplacement)
  {
    EXPECT_THROW((SqliteStorage{_path, {0, 10}}), std::invalid_argument);
    EXPECT_THROW((SqliteStorage{_path, {2, -1}}), std::invalid_argument);
    const ConfigurationLimits limits{2, 10};
    const SqliteStorage::RaftCheckpoint checkpoint{1, 1, {1, 2, 3}};
    {
      SqliteStorage source{_image, limits};
      ASSERT_TRUE(source.apply_raft_mutation(update(), kCommandHash, {1, kNowMs}).data_changed);
      source.record_raft_checkpoint(checkpoint);
    }
    EXPECT_THROW((SqliteStorage{_image, {2, 11}}), std::runtime_error);
    {
      SqliteStorage destination{_path, limits};
      destination.restore_raft_snapshot(_image, checkpoint);
      EXPECT_EQ(scalar("SELECT configuration_bytes FROM raft_state"), 10);
      EXPECT_EQ(destination.apply_raft_mutation(update("12345"), kCommandHash, {2, kNowMs}).result.status(),
                WriteStatus::kCapacityExceeded);
    }
    execute_sql("UPDATE raft_state SET configuration_bytes = 0");
    EXPECT_THROW((SqliteStorage{_path, limits}), std::runtime_error);
  }

  TEST_F(SqliteStorageTest, DoesNotReplaceLocalStateWithAnImageFromAnotherCapacityPolicy)
  {
    const SqliteStorage::RaftCheckpoint checkpoint{3, 1, {1, 2, 3}};
    {
      SqliteStorage source{_image, {2, 10}};
      source.apply_raft_progress(3);
      source.record_raft_checkpoint(checkpoint);
    }
    SqliteStorage writer{_path, {2, 20}};
    ASSERT_TRUE(writer.apply_raft_mutation(update(), kCommandHash, {1, kNowMs}).data_changed);
    EXPECT_THROW(writer.restore_raft_snapshot(_image, checkpoint), std::runtime_error);
    EXPECT_EQ(writer.raft_applied_index(), 1);
    EXPECT_EQ(writer.read_state("app", "key").value(), "base");
  }

  TEST_F(SqliteStorageTest, ReturnsPagesToTheFilesystemAfterLargeDeletes)
  {
    SqliteStorage writer{_path};
    ASSERT_EQ(scalar("PRAGMA auto_vacuum"), 1);
    const std::string value(2 << 20, 'x');
    ASSERT_TRUE(writer.apply_raft_mutation(update(value), kCommandHash, {1, kNowMs}).data_changed);
    execute_sql("PRAGMA wal_checkpoint(TRUNCATE)");
    const auto full_size{std::filesystem::file_size(_path)};
    ASSERT_GT(full_size, value.size());

    ASSERT_TRUE(writer.apply_raft_mutation(erase(), kCommandHash, {2, kNowMs}).data_changed);
    EXPECT_EQ(scalar("PRAGMA freelist_count"), 0);
    execute_sql("PRAGMA wal_checkpoint(TRUNCATE)");
    EXPECT_LT(std::filesystem::file_size(_path), full_size / 4);
  }

  TEST_F(SqliteStorageTest, CancelledExportImmediatelyReleasesItsPinnedReadTransaction)
  {
    SqliteStorage writer{_path};
    writer.apply_raft_progress(1);
    SqliteStorage::ReadSnapshot view{_path, 1};
    writer.apply_raft_progress(2);
    std::stop_source stop;
    stop.request_stop();
    EXPECT_THROW(view.backup_to(_image, stop.get_token()), std::runtime_error);
    EXPECT_THROW(view.backup_to(_image), std::logic_error);
    EXPECT_EQ(scalar("PRAGMA wal_checkpoint(TRUNCATE)"), 0);
    EXPECT_EQ(writer.raft_applied_index(), 2);
  }

  TEST_F(SqliteStorageTest, ExportsThePinnedPrefixWhileNewWritesCommit)
  {
    SqliteStorage writer{_path};
    const auto first{update("before")};
    ASSERT_TRUE(writer.apply_raft_mutation(first, kCommandHash, {1, kNowMs}).data_changed);
    {
      SqliteStorage::ReadSnapshot view{_path, 1};
      ASSERT_TRUE(writer.apply_raft_mutation(update("after"), kCommandHash, {2, kNowMs + 1}).data_changed);
      EXPECT_THROW((SqliteStorage::ReadSnapshot{_path, 1}), std::runtime_error);
      view.backup_to(_image);
    }

    EXPECT_EQ(writer.raft_applied_index(), 2);
    EXPECT_EQ(writer.read_state("app", "key").value(), "after");
    EXPECT_FALSE(std::filesystem::exists(_image.string() + "-wal"));
    EXPECT_FALSE(std::filesystem::exists(_image.string() + "-shm"));
    SqliteStorage snapshot{_image};
    EXPECT_EQ(snapshot.raft_applied_index(), 1);
    EXPECT_EQ(snapshot.read_state("app", "key").value(), "before");
    const auto retry{snapshot.apply_raft_mutation(first, kCommandHash, {3, kNowMs + 2})};
    EXPECT_EQ(retry.result.revision(), 1);
    EXPECT_FALSE(retry.data_changed);
  }

  TEST_F(SqliteStorageTest, OnlyCheckpointsTheExactAppliedPrefixAndKeepsItAcrossRestart)
  {
    const SqliteStorage::RaftCheckpoint checkpoint{12, 3, {1, 2, 3}};
    {
      SqliteStorage writer{_path};
      EXPECT_FALSE(writer.raft_checkpoint());
      writer.apply_raft_progress(11);
      EXPECT_THROW(writer.record_raft_checkpoint(checkpoint), std::runtime_error);
      writer.apply_raft_progress(12);
      writer.record_raft_checkpoint(checkpoint);
      writer.record_raft_checkpoint(checkpoint);
      EXPECT_THROW(writer.record_raft_checkpoint({12, 4, {1, 2, 3}}), std::runtime_error);
      EXPECT_THROW(writer.record_raft_checkpoint({12, 3, {4}}), std::runtime_error);
      writer.apply_raft_progress(13);
      EXPECT_THROW(writer.record_raft_checkpoint(checkpoint), std::runtime_error);
    }
    SqliteStorage reopened{_path};
    EXPECT_EQ(reopened.raft_applied_index(), 13);
    EXPECT_EQ(reopened.raft_checkpoint(), checkpoint);
    EXPECT_FALSE(std::filesystem::exists(_image));
  }

  TEST_F(SqliteStorageTest, InstallsCheckpointAndDataTogetherOnlyForMatchingNewerImages)
  {
    const SqliteStorage::RaftCheckpoint checkpoint{8, 2, {1, 2}};
    const auto original{update("recovered")};
    {
      SqliteStorage source{_image};
      ASSERT_TRUE(source.apply_raft_mutation(original, kCommandHash, {8, kNowMs}).data_changed);
      source.record_raft_checkpoint(checkpoint);
    }
    SqliteStorage destination{_path};
    const auto local_id{destination.database_id()};
    ASSERT_NE(local_id, SqliteStorage{_image}.database_id());
    ASSERT_TRUE(destination.apply_raft_mutation(update("local"), kCommandHash, {3, kNowMs - 1}).data_changed);
    EXPECT_THROW(destination.restore_raft_snapshot(_image, {9, 2, {1, 2}}), std::runtime_error);
    EXPECT_THROW(destination.restore_raft_snapshot(_image, {8, 3, {1, 2}}), std::runtime_error);
    EXPECT_THROW(destination.restore_raft_snapshot(_image, {8, 2, {1, 3}}), std::runtime_error);
    EXPECT_EQ(destination.read_state("app", "key").value(), "local");
    EXPECT_FALSE(destination.raft_checkpoint());

    ASSERT_NO_FATAL_FAILURE(execute_sql(R"sql(
      CREATE TRIGGER abort_restore BEFORE UPDATE OF applied_index ON raft_state
        BEGIN SELECT RAISE(ABORT, 'interrupt snapshot installation'); END;
    )sql"));
    EXPECT_THROW(destination.restore_raft_snapshot(_image, checkpoint), std::runtime_error);
    EXPECT_EQ(destination.read_state("app", "key").value(), "local");
    EXPECT_EQ(destination.raft_applied_index(), 3);
    ASSERT_NO_FATAL_FAILURE(execute_sql("DROP TRIGGER abort_restore"));
    destination.restore_raft_snapshot(_image, checkpoint);
    EXPECT_EQ(SqliteStorage{_path}.database_id(), local_id);
    EXPECT_EQ(destination.raft_applied_index(), 8);
    EXPECT_EQ(destination.raft_checkpoint(), checkpoint);
    EXPECT_EQ(destination.read_state("app", "key").value(), "recovered");
    EXPECT_EQ(scalar("SELECT applied_time_ms FROM raft_state"), kNowMs);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 1);
    const auto retry{destination.apply_raft_mutation(original, kCommandHash, {9, kNowMs - 5})};
    EXPECT_EQ(retry.result.revision(), 8);
    EXPECT_FALSE(retry.data_changed);
    EXPECT_THROW(destination.restore_raft_snapshot(_image, checkpoint), std::runtime_error);
    EXPECT_EQ(destination.raft_applied_index(), 9);
  }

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
    EXPECT_EQ(scalar("SELECT applied_time_ms FROM raft_state"), 0);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 0);

    ASSERT_NO_FATAL_FAILURE(execute_sql("DROP TRIGGER reject_at_commit"));
    const auto accepted{writer.apply_raft_mutation(mutation, kCommandHash, {1, kNowMs})};
    EXPECT_TRUE(accepted.result.success());
    EXPECT_TRUE(accepted.data_changed);
    EXPECT_EQ(reader.read_state("app", "key").value(), "base");
    EXPECT_EQ(reader.raft_applied_index(), 1);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 1);
  }

  TEST_F(SqliteStorageTest, ReplicatedTimeNeverRegressesAcrossRestartsOrLeaderChanges)
  {
    {
      SqliteStorage storage{_path};
      ASSERT_TRUE(storage.apply_raft_mutation(update(), kCommandHash, {2, kNowMs}).result.success());
      ASSERT_TRUE(storage.apply_raft_mutation(update(), kCommandHash, {4, kNowMs + 1000}).result.success());
      storage.apply_raft_progress(5);
    }
    SqliteStorage reopened{_path};
    ASSERT_TRUE(reopened.apply_raft_mutation(update(), kCommandHash, {6, kNowMs - 1000}).result.success());
    EXPECT_EQ(scalar("SELECT applied_time_ms FROM raft_state"), kNowMs + 1000);
    EXPECT_THROW(reopened.apply_raft_mutation(update(), kCommandHash, {7, -1}), std::invalid_argument);
    EXPECT_EQ(reopened.raft_applied_index(), 6);
    EXPECT_EQ(scalar("SELECT applied_time_ms FROM raft_state"), kNowMs + 1000);
  }

  TEST_F(SqliteStorageTest, ObservesPresenceAndAbsenceAtTheAppliedPrefix)
  {
    SqliteStorage writer{_path};
    SqliteStorage reader{_path};
    EXPECT_EQ(reader.read_state("app", "key").revision(), StateRevision(0, std::nullopt));
    ASSERT_TRUE(writer.apply_raft_mutation(update(), kCommandHash, {4, kNowMs}).result.success());
    writer.apply_raft_progress(9);
    const auto read{writer.read_state("app", "key")};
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
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM configuration"), 1);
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
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM configuration"), 0);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND "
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
      storage.apply_raft_progress(4);
      const auto read{storage.read_state("app", "key")};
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
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 2);

    const auto late{storage.apply_raft_mutation(first, kCommandHash, {4, deadline})};
    EXPECT_EQ(late.result.status(), WriteStatus::kExpired);
    EXPECT_FALSE(late.result.revision());
    EXPECT_FALSE(late.data_changed);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 0);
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
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 0);
    EXPECT_EQ(storage.read_state("app", "key").revision(), StateRevision(3, std::nullopt));
    const Mutation allowed{Uuid::generate_v7(kNowMs + lead), "app", "key", "allowed"};
    EXPECT_TRUE(storage.apply_raft_mutation(allowed, kCommandHash, {4, kNowMs}).data_changed);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 1);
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
      EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 1);
      EXPECT_EQ(scalar("SELECT log_index FROM request_result"), 3);
    }

    SqliteStorage reopened{_path};
    const auto replay{reopened.apply_raft_mutation(deletion, kCommandHash, {4, kNowMs + 1})};
    EXPECT_EQ(replay.result.status(), WriteStatus::kExpired);
    EXPECT_FALSE(replay.data_changed);
    const auto current{reopened.read_state("app", "key")};
    EXPECT_EQ(current.value(), "recreated");
    EXPECT_EQ(current.revision(), StateRevision(4, 3));
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 1);
  }

  TEST_F(SqliteStorageTest, PrunesAtMost64ResultsPerWriteAndRejectsExpiredRowsStillInTheBacklog)
  {
    SqliteStorage storage{_path};
    constexpr auto deadline{kNowMs + cipple::entity::kWriteLifetimeMs};
    const Mutation last{*Uuid::last_v7_at_or_before(kNowMs), "app", "key", "old"};
    ASSERT_TRUE(storage.apply_raft_mutation(last, kCommandHash, {1, kNowMs}).data_changed);
    for (std::int64_t index{2}; index <= 130; ++index)
    {
      ASSERT_TRUE(storage.apply_raft_mutation(update(), kCommandHash, {index, kNowMs}).data_changed);
    }
    const Mutation live{Uuid::generate_v7(kNowMs + 1), "app", "key", "live"};
    const auto original{storage.apply_raft_mutation(live, kCommandHash, {131, kNowMs + 1})};
    ASSERT_TRUE(original.data_changed);
    EXPECT_EQ(storage.read_state("app", "key").revision().observed(), 131);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 131);

    for (std::int64_t batch{1}; batch <= 2; ++batch)
    {
      const auto stale{storage.apply_raft_mutation(last, kCommandHash, {132 + batch, deadline})};
      EXPECT_EQ(stale.result.status(), WriteStatus::kExpired);
      EXPECT_FALSE(stale.data_changed);
      EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 131 - 64 * batch);
      EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result WHERE log_index = 1"), 1);
    }
    const auto retry{storage.apply_raft_mutation(live, kCommandHash, {135, deadline})};
    EXPECT_EQ(retry.result, original.result);
    EXPECT_FALSE(retry.data_changed);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 1);
    EXPECT_EQ(scalar("SELECT log_index FROM request_result"), 131);
    EXPECT_EQ(storage.read_state("app", "key").value(), "live");
  }

  TEST_F(SqliteStorageTest, ExpiredConditionalFailureCannotBecomeASuccessAfterCollection)
  {
    SqliteStorage storage{_path};
    constexpr auto deadline{kNowMs + cipple::entity::kWriteLifetimeMs};
    ASSERT_TRUE(storage.apply_raft_mutation(update(), kCommandHash, {1, kNowMs}).data_changed);
    const Mutation create{Uuid::generate_v7(kNowMs), "app", "key", "stale", WriteCondition::if_absent()};
    const auto conflict{storage.apply_raft_mutation(create, kCommandHash, {2, kNowMs})};
    ASSERT_EQ(conflict.result.status(), WriteStatus::kVersionConflict);
    const Mutation fresh{Uuid::generate_v7(deadline), "app", "key", std::nullopt};
    ASSERT_TRUE(storage.apply_raft_mutation(fresh, kCommandHash, {3, deadline}).data_changed);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 1);
    const auto replay{storage.apply_raft_mutation(create, kCommandHash, {4, deadline})};
    EXPECT_EQ(replay.result.status(), WriteStatus::kExpired);
    EXPECT_FALSE(replay.data_changed);
    EXPECT_FALSE(storage.read_state("app", "key").value());
  }

  TEST_F(SqliteStorageTest, CollectionAndAppliedTimeRollBackWithTheWrite)
  {
    SqliteStorage storage{_path};
    constexpr auto deadline{kNowMs + cipple::entity::kWriteLifetimeMs};
    ASSERT_TRUE(storage.apply_raft_mutation(update(), kCommandHash, {1, kNowMs}).data_changed);
    ASSERT_NO_FATAL_FAILURE(execute_sql(R"sql(
      CREATE TABLE hold_result (
        uuid BLOB REFERENCES request_result(uuid) DEFERRABLE INITIALLY DEFERRED
      );
      INSERT INTO hold_result SELECT uuid FROM request_result;
    )sql"));
    const Mutation fresh{Uuid::generate_v7(deadline), "app", "key", "new"};
    EXPECT_THROW(storage.apply_raft_mutation(fresh, kCommandHash, {2, deadline}), std::runtime_error);
    EXPECT_EQ(scalar("SELECT applied_time_ms FROM raft_state"), kNowMs);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 1);
    EXPECT_EQ(scalar("SELECT log_index FROM request_result"), 1);
    EXPECT_EQ(storage.read_state("app", "key").value(), "base");
    ASSERT_NO_FATAL_FAILURE(execute_sql("DROP TABLE hold_result"));
    EXPECT_TRUE(storage.apply_raft_mutation(fresh, kCommandHash, {2, deadline}).data_changed);
    EXPECT_EQ(scalar("SELECT COUNT(*) FROM request_result"), 1);
    EXPECT_EQ(scalar("SELECT log_index FROM request_result"), 2);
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
