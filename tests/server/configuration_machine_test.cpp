#include <gtest/gtest.h>

#include <libnuraft/buffer.hxx>
#include <libnuraft/cluster_config.hxx>
#include <libnuraft/srv_config.hxx>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <future>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "binary/buffer_writer.hpp"
#include "protocol/configuration/put_request.hpp"
#include "raft/configuration_machine.hpp"
#include "storage/sqlite_storage.hpp"
#include "uuid.hpp"

namespace
{
  using namespace std::chrono_literals;
  using cipple::raft::ConfigurationMachine;

  void put(ConfigurationMachine& machine, const nuraft::ulong index, std::string value)
  {
    constexpr std::int64_t now{1'700'000'000'000};
    cipple::tcp::BufferWriter writer;
    writer.write_i64(now);
    cipple::message::PutRequest{cipple::Uuid::generate_v7(now), "app", "key", std::move(value)}.encode(writer);
    auto entry{nuraft::buffer::alloc(writer.size())};
    entry->put_raw(writer.bytes().data(), writer.size());
    entry->pos(0);
    machine.commit(index, *entry);
  }

  void checkpoint(ConfigurationMachine& machine)
  {
    auto config{nuraft::cs_new<nuraft::cluster_config>(1)};
    config->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(1, "127.0.0.1:7101"));
    nuraft::snapshot boundary{machine.last_commit_index(), 4, config};
    bool completed{false};
    nuraft::async_result<bool>::handler_type report = [&](bool ok, const auto& error)
    {
      completed = ok && !error;
    };
    machine.create_snapshot(boundary, report);
    if (!completed)
    {
      throw std::runtime_error{"failed to checkpoint test state machine"};
    }
  }

  struct Transfer
  {
    ConfigurationMachine& leader;
    void* context{nullptr};

    ~Transfer() noexcept
    {
      leader.free_user_snp_ctx(context);
    }
  };

  class ConfigurationMachineTest : public testing::Test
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

    void export_image()
    {
      ConfigurationMachine leader{_directory / "leader.db", {}};
      put(leader, 1, "old");
      checkpoint(leader);
      put(leader, 2, _value);
      ASSERT_FALSE(std::filesystem::exists(_outgoing));

      Transfer transfer{leader};
      bool last{false};
      nuraft::ptr<nuraft::buffer> bytes;
      const auto stale{leader.last_snapshot()};
      ASSERT_EQ(leader.read_logical_snp_obj(*stale, transfer.context, 0, bytes, last), -1);
      ASSERT_FALSE(transfer.context);
      const std::jthread worker{[&](const std::stop_token stop)
      {
        leader.serve_snapshot_requests(stop, [&] { checkpoint(leader); });
      }};
      const auto deadline{std::chrono::steady_clock::now() + 3s};
      do
      {
        _snapshot = leader.last_snapshot();
        if (leader.read_logical_snp_obj(*_snapshot, transfer.context, 0, bytes, last) == 0)
        {
          break;
        }
        std::this_thread::sleep_for(5ms);
      } while (std::chrono::steady_clock::now() < deadline);
      ASSERT_TRUE(bytes);
      ASSERT_FALSE(last);
      ASSERT_EQ(_snapshot->get_last_log_idx(), 2);
      ASSERT_TRUE(std::filesystem::exists(_outgoing));
      _objects.push_back(std::move(bytes));

      // The marked prefix must stay readable even if compaction advances between chunks.
      put(leader, 3, "later");
      checkpoint(leader);
      ASSERT_EQ(leader.last_snapshot()->get_last_log_idx(), 3);
      while (!last)
      {
        ASSERT_EQ(leader.read_logical_snp_obj(*_snapshot, transfer.context, _objects.size(), bytes, last), 0);
        ASSERT_TRUE(bytes);
        _objects.push_back(std::move(bytes));
      }
      ASSERT_GE(_objects.size(), 4u);
      leader.free_user_snp_ctx(transfer.context);
      EXPECT_FALSE(std::filesystem::exists(_outgoing));
    }

    void receive(ConfigurationMachine& follower, const std::size_t count) const
    {
      for (nuraft::ulong i{0}; i < count; ++i)
      {
        auto next{i};
        ASSERT_TRUE(follower.begin_snapshot_object(*_snapshot, i));
        follower.save_logical_snp_obj(*_snapshot, next, *_objects[i], i == 0, i + 1 == _objects.size());
        ASSERT_EQ(next, i + 1);
      }
    }

    void check_installed(ConfigurationMachine& follower) const
    {
      ASSERT_EQ(follower.last_commit_index(), 2);
      const auto checkpoint{follower.last_snapshot()};
      ASSERT_TRUE(checkpoint);
      EXPECT_EQ(checkpoint->get_last_log_idx(), 2);
      EXPECT_EQ(checkpoint->get_last_log_term(), 4);
      EXPECT_EQ(checkpoint->get_last_config()->get_servers().size(), 1u);
      EXPECT_EQ(follower.reader().read_state("app", "key").value(), _value);
      EXPECT_FALSE(std::filesystem::exists(_pending));
      EXPECT_FALSE(std::filesystem::exists(_done));
    }

    const std::filesystem::path _directory{
      std::filesystem::temp_directory_path() / ("cipple-install-" + cipple::Uuid::generate().to_string())
    };
    const std::filesystem::path _outgoing{_directory / "leader.db.snapshot.outgoing"};
    const std::filesystem::path _db{_directory / "follower.db"};
    const std::filesystem::path _pending{_directory / "follower.db.snapshot.pending"};
    const std::filesystem::path _done{_directory / "follower.db.snapshot.pending.done"};
    const std::string _value = std::string(512u << 10, 'B');
    nuraft::ptr<nuraft::snapshot> _snapshot;
    std::vector<nuraft::ptr<nuraft::buffer>> _objects;
  };

  TEST_F(ConfigurationMachineTest, ReadIndexWaitsForAppliedStateAndHonorsDeadline)
  {
    using Clock = std::chrono::steady_clock;
    ConfigurationMachine machine{_directory / "app.db", {}};
    put(machine, 1, "old");
    EXPECT_FALSE(machine.wait_until_applied(2, Clock::now() + 10ms));
    auto waiting{std::async(std::launch::async, [&]
    {
      return machine.wait_until_applied(2, Clock::now() + 3s);
    })};
    EXPECT_EQ(waiting.wait_for(30ms), std::future_status::timeout);
    put(machine, 2, "current");
    ASSERT_EQ(waiting.wait_for(1s), std::future_status::ready);
    EXPECT_TRUE(waiting.get());
    EXPECT_EQ(machine.reader().read_state("app", "key").value(), "current");
  }

  TEST_F(ConfigurationMachineTest, CheckpointsOnEitherAppliedByteVolumeOrIndexDistance)
  {
    ConfigurationMachine machine{_directory / "app.db", {}};
    put(machine, 1, "base");
    machine.configure_checkpoints(3, (32u << 20) - 1);
    EXPECT_FALSE(machine.chk_create_snapshot());
    put(machine, 2, "new");
    EXPECT_TRUE(machine.chk_create_snapshot());
    checkpoint(machine);
    EXPECT_FALSE(machine.chk_create_snapshot());
    put(machine, 3, "a");
    put(machine, 4, "b");
    EXPECT_FALSE(machine.chk_create_snapshot());
    put(machine, 5, "c");
    EXPECT_TRUE(machine.chk_create_snapshot());
  }

  TEST_F(ConfigurationMachineTest, SendsOneExactPrefixWhileTheLeaderAdvances)
  {
    ASSERT_NO_FATAL_FAILURE(export_image());
    bool woke_all{false};
    ConfigurationMachine follower{_db, [&](const auto& key) { woke_all = !key; }};
    ASSERT_NO_FATAL_FAILURE(receive(follower, _objects.size()));
    ASSERT_TRUE(std::filesystem::exists(_done));
    follower.expire_partial_snapshot(std::chrono::steady_clock::now() + 1h);
    EXPECT_FALSE(follower.begin_snapshot_object(*_snapshot, 0));
    EXPECT_FALSE(woke_all);
    ASSERT_TRUE(follower.apply_snapshot(*_snapshot));
    EXPECT_TRUE(woke_all);
    check_installed(follower);
  }

  TEST_F(ConfigurationMachineTest, ExpiresOnlyIdlePartialTransfersAndAllowsAFreshHeader)
  {
    ASSERT_NO_FATAL_FAILURE(export_image());
    ConfigurationMachine follower{_db, {}};
    ASSERT_NO_FATAL_FAILURE(receive(follower, 2));
    follower.expire_partial_snapshot(std::chrono::steady_clock::now());
    ASSERT_TRUE(std::filesystem::exists(_pending));
    ASSERT_TRUE(follower.begin_snapshot_object(*_snapshot, 2));
    follower.expire_partial_snapshot(std::chrono::steady_clock::now() + 1h);
    ASSERT_TRUE(std::filesystem::exists(_pending));
    nuraft::ulong next{2};
    follower.save_logical_snp_obj(*_snapshot, next, *_objects[2], false, false);
    ASSERT_EQ(next, 3);

    follower.expire_partial_snapshot(std::chrono::steady_clock::now() + 1h);
    EXPECT_FALSE(std::filesystem::exists(_pending));
    EXPECT_FALSE(follower.begin_snapshot_object(*_snapshot, 3));
    EXPECT_EQ(follower.last_commit_index(), 0);
    ASSERT_NO_FATAL_FAILURE(receive(follower, _objects.size()));
    ASSERT_TRUE(follower.apply_snapshot(*_snapshot));
    check_installed(follower);
  }

  TEST_F(ConfigurationMachineTest, RestartsWithoutInstallingPartialChunks)
  {
    ASSERT_NO_FATAL_FAILURE(export_image());
    {
      ConfigurationMachine follower{_db, {}};
      put(follower, 1, "original");
      ASSERT_NO_FATAL_FAILURE(receive(follower, 2));
      EXPECT_FALSE(follower.begin_snapshot_object(*_snapshot, 3));
      ASSERT_TRUE(std::filesystem::exists(_pending));
      ASSERT_FALSE(std::filesystem::exists(_done));
    }
    EXPECT_FALSE(std::filesystem::exists(_pending));
    // A hard process kill bypasses the destructor and leaves the partial file.
    std::ofstream{_pending} << "incomplete image";
    std::ofstream{_directory / "follower.db.snapshot.pending.done.tmp"} << "incomplete marker";
    ConfigurationMachine reopened{_db, {}};
    EXPECT_EQ(reopened.last_commit_index(), 1);
    EXPECT_FALSE(reopened.last_snapshot());
    EXPECT_EQ(reopened.reader().read_state("app", "key").value(), "original");
    EXPECT_FALSE(std::filesystem::exists(_pending));
    EXPECT_FALSE(std::filesystem::exists(_directory / "follower.db.snapshot.pending.done.tmp"));
    // A stale continuation must be declined before it can enter NuRaft's
    // fatal installation error path. Restarting at zero still succeeds.
    EXPECT_FALSE(reopened.begin_snapshot_object(*_snapshot, 2));
    ASSERT_NO_FATAL_FAILURE(receive(reopened, _objects.size()));
    ASSERT_TRUE(reopened.apply_snapshot(*_snapshot));
    check_installed(reopened);
  }

  TEST_F(ConfigurationMachineTest, FinishesAnInterruptedInstallationAndRetiresItsMarker)
  {
    ASSERT_NO_FATAL_FAILURE(export_image());
    {
      ConfigurationMachine follower{_db, {}};
      ASSERT_NO_FATAL_FAILURE(receive(follower, _objects.size()));
      ASSERT_TRUE(std::filesystem::exists(_done));
      EXPECT_EQ(follower.last_commit_index(), 0);
    }
    {
      ConfigurationMachine reopened{_db, {}};
      check_installed(reopened);
    }
    ConfigurationMachine again{_db, {}};
    check_installed(again);
  }

  TEST_F(ConfigurationMachineTest, RetiresACompleteMarkerAfterAnAlreadyCommittedRestore)
  {
    ASSERT_NO_FATAL_FAILURE(export_image());
    {
      ConfigurationMachine follower{_db, {}};
      ASSERT_NO_FATAL_FAILURE(receive(follower, _objects.size()));
      ASSERT_TRUE(follower.apply_snapshot(*_snapshot));
      // Recreate the durable files as they were just before marker removal.
      ASSERT_NO_FATAL_FAILURE(receive(follower, _objects.size()));
    }
    ConfigurationMachine reopened{_db, {}};
    check_installed(reopened);
  }

  TEST_F(ConfigurationMachineTest, RefusesToOpenWithACorruptCompletedImage)
  {
    ASSERT_NO_FATAL_FAILURE(export_image());
    {
      ConfigurationMachine follower{_db, {}};
      put(follower, 1, "original");
      ASSERT_NO_FATAL_FAILURE(receive(follower, _objects.size()));
    }
    std::fstream{_pending, std::ios::in | std::ios::out | std::ios::binary}.put('!');
    EXPECT_THROW((ConfigurationMachine{_db, {}}), std::runtime_error);
    EXPECT_TRUE(std::filesystem::exists(_done));
    EXPECT_EQ(cipple::storage::SqliteStorage{_db}.read_state("app", "key").value(), "original");
  }
}
