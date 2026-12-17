#pragma once
#include <array>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <stop_token>

#include "storage/sqlite_storage.hpp"

namespace cipple::raft
{
  // A replica has at most one outgoing SQLite image. Peers requesting the
  // same prefix share it, but each reads with its own file position.
  class SnapshotExporter final
  {
  public:
    struct Image
    {
      Image(std::filesystem::path path, std::uint64_t index);
      ~Image() noexcept;
      Image(const Image&) = delete;
      Image& operator=(const Image&) = delete;

      const std::filesystem::path path;
      const std::uint64_t index;
      std::uint64_t size{0};
      std::array<std::uint8_t, 32> sha256{};
    };

    explicit SnapshotExporter(std::filesystem::path database);

    // Called by NuRaft with the peer lock held. A miss requests background
    // work and lets NuRaft retry with the most recent checkpoint.
    std::shared_ptr<const Image> acquire(std::uint64_t index);
    bool can_checkpoint(std::uint64_t applied_index, bool byte_limit_reached = false) const noexcept;

    // Called while applying is serialized, either on a matching checkpoint
    // or just after a fresh checkpoint has been committed.
    void pin_if_requested(std::int64_t index) noexcept;
    void run(std::stop_token stop, const std::function<void()>& prepare);

  private:
    std::shared_ptr<const Image> export_image(std::stop_token stop);

    const std::filesystem::path _database;
    const std::filesystem::path _path;
    mutable std::mutex _mutex;
    std::condition_variable_any _wakeup;
    bool _requested{false};
    std::uint64_t _index{0};
    std::unique_ptr<storage::SqliteStorage::ReadSnapshot> _view;
    std::shared_ptr<const Image> _ready;
    std::weak_ptr<const Image> _active;
    std::uint64_t _resume_compaction_at{0};
  };
}
