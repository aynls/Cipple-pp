#include "raft/snapshot_exporter.hpp"

#include <chrono>
#include <iostream>
#include <utility>

#include "raft/sha256.hpp"

namespace cipple::raft
{
  namespace
  {
    // A peer may go away between asking for an image and opening its first chunk.
    constexpr auto kUnclaimedLifetime{std::chrono::seconds{5}};
    // Keep one default NuRaft append batch available after handing off an image.
    // If the peer stalls, log compaction must still be able to move on.
    constexpr std::uint64_t kCatchUpTail{100};

    std::filesystem::path outgoing_path(std::filesystem::path database)
    {
      database += ".snapshot.outgoing";
      return database;
    }

    void remove_export(const std::filesystem::path& path) noexcept
    {
      std::error_code error;
      std::filesystem::remove(path, error);
      if (error)
      {
        std::cerr << "Removing temporary snapshot failed: " << error.message() << '\n';
      }
    }
  }

  SnapshotExporter::Image::Image(std::filesystem::path file, const std::uint64_t log_index)
    : path{std::move(file)}
      , index{log_index}
  {
  }

  SnapshotExporter::Image::~Image() noexcept
  {
    remove_export(path);
  }

  SnapshotExporter::SnapshotExporter(std::filesystem::path database)
    : _database{std::move(database)}
      , _path{outgoing_path(_database)}
  {
    // Only our exact staging names are disposable. A previous process may
    // have stopped halfway through the SQLite backup.
    for (const auto* suffix : {"", "-journal", "-wal", "-shm"})
    {
      auto path{_path};
      path += suffix;
      remove_export(path);
    }
  }

  std::shared_ptr<const SnapshotExporter::Image> SnapshotExporter::acquire(const std::uint64_t index)
  {
    const std::lock_guard lock{_mutex};
    if (_ready && _ready->index == index)
    {
      _active = _ready;
      // NuRaft frees the snapshot context before requesting the first log
      // batch. Keep this boundary independent of the lifetime of the file.
      _resume_compaction_at = index + kCatchUpTail;
      _wakeup.notify_one();
      return std::exchange(_ready, {});
    }
    if (auto active{_active.lock()})
    {
      return active->index == index ? active : nullptr;
    }
    if (!_requested && !_ready)
    {
      _requested = true;
      _wakeup.notify_one();
    }
    return {};
  }

  bool SnapshotExporter::can_checkpoint(const std::uint64_t applied_index, const bool byte_limit_reached) const noexcept
  {
    const std::lock_guard lock{_mutex};
    // Keep the advertised index stable until NuRaft can open object zero.
    // A short catch-up tail must not retain hundreds of large values.
    return !_requested && !_ready && (byte_limit_reached || applied_index >= _resume_compaction_at);
  }

  void SnapshotExporter::pin_if_requested(const std::int64_t index) noexcept
  {
    const std::lock_guard lock{_mutex};
    if (!_requested || _index)
    {
      return;
    }
    try
    {
      _view = std::make_unique<storage::SqliteStorage::ReadSnapshot>(_database, index);
      _index = static_cast<std::uint64_t>(index);
    }
    catch (const std::exception& error)
    {
      std::cerr << "Opening snapshot read view failed: " << error.what() << '\n';
    }
  }

  std::shared_ptr<const SnapshotExporter::Image> SnapshotExporter::export_image(const std::stop_token stop)
  {
    std::unique_ptr<storage::SqliteStorage::ReadSnapshot> view;
    std::uint64_t index;
    {
      const std::lock_guard lock{_mutex};
      view = std::move(_view);
      index = _index;
    }
    if (!view || stop.stop_requested())
    {
      return {};
    }
    auto image{std::make_shared<Image>(_path, index)};
    view->backup_to(_path, stop);
    if (stop.stop_requested())
    {
      return {};
    }
    image->size = std::filesystem::file_size(_path);
    image->sha256 = sha256_file(_path, image->size);
    return image;
  }

  void SnapshotExporter::run(const std::stop_token stop, const std::function<void()>& prepare)
  {
    std::unique_lock lock{_mutex};
    while (_wakeup.wait(lock, stop, [this] { return _requested; }))
    {
      lock.unlock();
      std::shared_ptr<const Image> image;
      try
      {
        prepare();
        image = export_image(stop);
      }
      catch (const std::exception& error)
      {
        if (!stop.stop_requested())
        {
          std::cerr << "Exporting snapshot failed: " << error.what() << '\n';
        }
      }
      lock.lock();
      _view.reset();
      _index = 0;
      _requested = false;
      if (image)
      {
        _ready = std::move(image);
        _wakeup.wait_for(lock, stop, kUnclaimedLifetime, [this] { return !_ready; });
        _ready.reset();
      }
      if (stop.stop_requested())
      {
        break;
      }
    }
  }
}
