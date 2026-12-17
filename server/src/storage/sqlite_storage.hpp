#pragma once
#include <array>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "entity/configuration_state.hpp"
#include "entity/configuration_write.hpp"
#include "uuid.hpp"

struct sqlite3;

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

    struct RaftSnapshotInfo
    {
      std::uint64_t log_index{0};
      std::uint64_t log_term{0};
      std::uint64_t file_size{0};
      std::array<std::uint8_t, 32> sha256{};
      // Serialized nuraft::snapshot, including its log index, term and cluster config.
      std::vector<std::uint8_t> metadata;
    };

    // Opens a file-backed Raft state machine and requires WAL mode.
    explicit SqliteStorage(const std::filesystem::path& path);
    ~SqliteStorage() noexcept;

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
    std::optional<RaftSnapshotInfo> raft_snapshot_info() const;
    void record_raft_snapshot(const RaftSnapshotInfo& snapshot);
    // Restores a complete SQLite snapshot image, then records its Raft metadata.
    // A crash between those two durable steps is repaired from the pending image
    // before the state machine is opened again.
    void restore_raft_snapshot(const std::filesystem::path& image, const RaftSnapshotInfo& snapshot);

    // A dedicated WAL reader fixes one applied prefix while the live writer advances.
    class ReadSnapshot;

  private:
    struct CloseDatabase
    {
      void operator()(sqlite3* db) const noexcept;
    };

    std::unique_ptr<sqlite3, CloseDatabase> _db;
    mutable std::mutex _mutex;
  };

  class SqliteStorage::ReadSnapshot final
  {
  public:
    ReadSnapshot(const std::filesystem::path& database, std::int64_t expected_index);
    void backup_to(const std::filesystem::path& destination) const;

  private:
    std::unique_ptr<sqlite3, CloseDatabase> _db;
  };
}
