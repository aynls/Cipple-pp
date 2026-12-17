#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <thread>

#include "raft/sha256.hpp"
#include "raft/snapshot_exporter.hpp"
#include "storage/sqlite_storage.hpp"
#include "uuid.hpp"

namespace
{
  using namespace std::chrono_literals;
  using cipple::raft::SnapshotExporter;
  using cipple::storage::SqliteStorage;

  class SnapshotExporterTest : public testing::Test
  {
  protected:
    void SetUp() override
    {
      ASSERT_TRUE(std::filesystem::create_directory(_directory));
    }

    void TearDown() override
    {
      std::error_code error;
      std::filesystem::remove_all(_directory, error);
      EXPECT_FALSE(error) << error.message();
    }

    static std::shared_ptr<const SnapshotExporter::Image> acquire(SnapshotExporter& sender, const std::uint64_t index)
    {
      const auto until{std::chrono::steady_clock::now() + 3s};
      do
      {
        if (auto image{sender.acquire(index)})
        {
          return image;
        }
        std::this_thread::sleep_for(5ms);
      } while (std::chrono::steady_clock::now() < until);
      return {};
    }

    const std::filesystem::path _directory{
      std::filesystem::temp_directory_path() / ("cipple-export-" + cipple::Uuid::generate().to_string())
    };
    const std::filesystem::path _db{_directory / "app.db"};
    const std::filesystem::path _temporary{_directory / "app.db.snapshot.outgoing"};
  };

  TEST_F(SnapshotExporterTest, ExportsOnlyOnDemandAndSharesUntilTheLastReaderLeaves)
  {
    SqliteStorage writer{_db};
    writer.apply_raft_progress(10);
    SnapshotExporter sender{_db};
    std::atomic_int preparations{0};
    const std::jthread worker{[&](const std::stop_token stop)
    {
      sender.run(stop, [&]
      {
        ++preparations;
        sender.pin_if_requested(10);
        writer.apply_raft_progress(11);
      });
    }};
    sender.pin_if_requested(9);
    EXPECT_FALSE(std::filesystem::exists(_temporary));
    EXPECT_TRUE(sender.can_checkpoint(10));
    EXPECT_EQ(preparations.load(), 0);

    ASSERT_FALSE(sender.acquire(9));
    EXPECT_FALSE(sender.can_checkpoint(10));
    EXPECT_FALSE(sender.can_checkpoint(10, true));
    auto first{acquire(sender, 10)};
    ASSERT_TRUE(first);
    EXPECT_FALSE(sender.can_checkpoint(26));
    EXPECT_FALSE(sender.can_checkpoint(109));
    EXPECT_TRUE(sender.can_checkpoint(26, true));
    EXPECT_TRUE(sender.can_checkpoint(110));
    EXPECT_EQ(first->index, 10);
    EXPECT_EQ(writer.raft_applied_index(), 11);
    EXPECT_EQ(first->sha256, cipple::raft::sha256_file(first->path, first->size));
    EXPECT_FALSE(sender.acquire(9));
    auto second{sender.acquire(10)};
    EXPECT_EQ(first, second);
    EXPECT_EQ(preparations.load(), 1);
    first.reset();
    EXPECT_TRUE(std::filesystem::exists(_temporary));
    EXPECT_FALSE(sender.can_checkpoint(26));
    second.reset();
    EXPECT_FALSE(std::filesystem::exists(_temporary));
    EXPECT_FALSE(sender.can_checkpoint(26));
    EXPECT_TRUE(sender.can_checkpoint(110));
  }

  TEST_F(SnapshotExporterTest, DiscardsAbandonedWorkWithoutSweepingSiblingFiles)
  {
    const auto notes{_directory / "app.db.snapshot.notes.txt"};
    std::ofstream{notes} << "owned by the application";
    std::ofstream{_temporary} << "incomplete export";
    SqliteStorage writer{_db};
    writer.apply_raft_progress(12);
    SnapshotExporter sender{_db};
    ASSERT_FALSE(std::filesystem::exists(_temporary));
    ASSERT_TRUE(std::filesystem::exists(notes));

    {
      const std::jthread worker{[&](const std::stop_token stop)
      {
        sender.run(stop, [&] { sender.pin_if_requested(12); });
      }};
      ASSERT_FALSE(sender.acquire(10));
      const auto until{std::chrono::steady_clock::now() + 3s};
      while (!std::filesystem::exists(_temporary) && std::chrono::steady_clock::now() < until)
      {
        std::this_thread::sleep_for(5ms);
      }
      EXPECT_TRUE(std::filesystem::exists(_temporary));
    }
    EXPECT_TRUE(sender.can_checkpoint(12));
    EXPECT_FALSE(std::filesystem::exists(_temporary));
    EXPECT_TRUE(std::filesystem::exists(notes));
  }
}
