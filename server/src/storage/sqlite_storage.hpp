#pragma once
#include <array>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "entity/configuration_state.hpp"
#include "entity/entity_message.hpp"

struct sqlite3;

namespace cipple::storage
{
  struct JournalEntry
  {
    std::int64_t sequence;
    entity::EntityMessage message;
  };

  enum class MessageUnavailable
  {
    kMissing,
    kRecycled,
  };

  class SqliteStorage final
  {
  public:
    struct RaftMutationResult
    {
      bool success{false};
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

    static constexpr std::size_t kRaftRetainedEvents{128};

    // Opens a file-backed Raft state machine and requires WAL mode.
    explicit SqliteStorage(const std::filesystem::path& path);
    ~SqliteStorage() noexcept;

    std::expected<entity::EntityMessage, MessageUnavailable> find_message(const Uuid& uuid) const;
    std::vector<JournalEntry> journal_after(std::string_view application_name, std::string_view key,
                                            std::int64_t after, std::int64_t limit) const;

    // Raft state-machine operations. Each apply variant persists the applied log
    // index in the same FULL synchronous transaction as its state-machine effect.
    // command_hash is the SHA-256 digest of the original encoded request.
    RaftMutationResult apply_raft_mutation(const entity::EntityMessage& message,
                                           std::span<const std::uint8_t> command_hash,
                                           std::int64_t log_index);
    entity::ConfigurationState apply_raft_get(std::string_view application_name, std::string_view key,
                                               std::int64_t log_index);
    entity::ConfigurationState read_state(std::string_view application_name, std::string_view key) const;
    void apply_raft_progress(std::int64_t log_index);

    std::int64_t raft_applied_index() const;
    std::optional<RaftSnapshotInfo> raft_snapshot_info() const;
    void record_raft_snapshot(const RaftSnapshotInfo& snapshot);
    // Restores a complete SQLite snapshot image, then records its Raft metadata.
    // A crash between those two durable steps is repaired from the pending image
    // before the state machine is opened again.
    void restore_raft_snapshot(const std::filesystem::path& image, const RaftSnapshotInfo& snapshot);
    // Consistently copies this database using SQLite's online backup API.
    void backup_database(const std::filesystem::path& destination) const;

    // Raft replay boundaries. The floor is the newest sequence trimmed from a
    // topic; the watermark never regresses when old delivery rows are removed.
    std::int64_t journal_floor(std::string_view application_name, std::string_view key) const;
    std::int64_t journal_watermark() const;

  private:
    struct CloseDatabase
    {
      void operator()(sqlite3* db) const noexcept;
    };

    std::unique_ptr<sqlite3, CloseDatabase> _db;
    mutable std::mutex _mutex;
  };
}
