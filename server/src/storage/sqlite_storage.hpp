#pragma once
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>

#include "entity/configuration_state.hpp"
#include "entity/configuration_write.hpp"
#include "storage/configuration_limits.hpp"
#include "storage/sqlite.hpp"
#include "uuid.hpp"

namespace cipple::storage
{
  // Both fields come from the replicated entry, never the applying replica's clock.
  struct ApplyContext
  {
    std::int64_t log_index;
    std::int64_t leader_time_ms;
  };

  // Borrowed for one synchronous application of a committed command.
  // nullopt deletes the row. An empty string is an ordinary value.
  struct Mutation
  {
    Uuid uuid;
    std::string_view application_name;
    std::string_view key;
    std::optional<std::string_view> value;
    entity::WriteCondition condition{};
  };

  class SqliteStorage final
  {
  public:
    struct RaftMutationResult
    {
      entity::WriteResult result;
      bool data_changed{false};
    };

    struct RaftCheckpoint
    {
      std::uint64_t log_index{0};
      std::uint64_t log_term{0};
      // Serialized nuraft::snapshot, including its log index, term and cluster config.
      std::vector<std::uint8_t> metadata;
      bool operator==(const RaftCheckpoint&) const noexcept;
    };

    // Opens a file-backed Raft state machine and requires WAL mode.
    explicit SqliteStorage(const std::filesystem::path& path, ConfigurationLimits limits = {});
    ~SqliteStorage() noexcept;
    const ConfigurationLimits& limits() const noexcept;
    // Local to this pair of database files, never adopted from a leader.
    std::int64_t database_id() const noexcept;
    bool ready_for_append();

    // Raft state-machine operations. Each apply variant persists the applied log
    // index in the same FULL synchronous transaction as its state-machine effect.
    // command_hash is the SHA-256 digest of the original encoded request.
    RaftMutationResult apply_raft_mutation(const Mutation& mutation, std::span<const std::uint8_t> command_hash,
                                           ApplyContext context);
    entity::ConfigurationState apply_raft_get(std::string_view application_name, std::string_view key,
                                              ApplyContext context);
    entity::ConfigurationState read_state(std::string_view application_name, std::string_view key) const;
    void apply_raft_progress(std::int64_t log_index);

    std::int64_t raft_applied_index() const;
    std::optional<RaftCheckpoint> raft_checkpoint() const;
    void record_raft_checkpoint(const RaftCheckpoint& checkpoint);
    // The image already contains its exact checkpoint. Restore both atomically.
    void restore_raft_snapshot(const std::filesystem::path& image, const RaftCheckpoint& checkpoint);

    // A dedicated WAL reader fixes one applied prefix while the live writer advances.
    class ReadSnapshot;

  private:
    const ConfigurationLimits _limits;
    std::int64_t _database_id{};
    sqlite::Wal _wal;
    sqlite::Database _db;
    mutable std::mutex _mutex;
  };

  class SqliteStorage::ReadSnapshot final
  {
  public:
    ReadSnapshot(const std::filesystem::path& database, std::int64_t expected_index);
    // Consumes the read transaction, even if copying is cancelled or fails.
    void backup_to(const std::filesystem::path& destination, std::stop_token stop = {});

  private:
    const std::chrono::steady_clock::time_point _deadline;
    sqlite::Database _db;
  };
}
