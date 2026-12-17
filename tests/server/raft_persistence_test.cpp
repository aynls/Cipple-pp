#include <gtest/gtest.h>
#include <sqlite3.h>

#include <libnuraft/buffer.hxx>
#include <libnuraft/log_entry.hxx>
#include <libnuraft/srv_state.hxx>

#include <filesystem>
#include <system_error>

#include "raft/raft_persistence.hpp"
#include "storage/sqlite.hpp"
#include "uuid.hpp"

namespace
{
  using cipple::raft::RaftOptions;
  using cipple::raft::RaftStateManager;

  class RaftPersistenceTest : public testing::Test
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

    static void append(nuraft::log_store& store, const nuraft::ulong term, const std::size_t bytes = 1)
    {
      auto entry{nuraft::cs_new<nuraft::log_entry>(term, nuraft::buffer::alloc(bytes))};
      store.append(entry);
    }

    static void vote_for_self(RaftStateManager& state)
    {
      nuraft::srv_state vote;
      vote.set_term(6);
      vote.set_voted_for(state.server_id());
      state.save_state(vote);
    }

    const std::filesystem::path _directory{
      std::filesystem::temp_directory_path() / ("cipple-raft-storage-" + cipple::Uuid::generate().to_string())
    };
    static constexpr std::int64_t kDatabaseId{-7};
    const RaftOptions _options{
      1, {{1, "127.0.0.1:7101"}, {2, "127.0.0.1:7102"}, {3, "127.0.0.1:7103"}}, _directory / "log.db"
    };
  };

  TEST_F(RaftPersistenceTest, RejectsAnApplicationDatabaseFromADifferentReplica)
  {
    EXPECT_FALSE(cipple::raft::bound_database_id(_options));
    {
      RaftStateManager state{_options, kDatabaseId};
    }
    EXPECT_EQ(cipple::raft::bound_database_id(_options), kDatabaseId);
    EXPECT_THROW((RaftStateManager{_options, 9}), std::runtime_error);
    EXPECT_NO_THROW((RaftStateManager{_options, kDatabaseId}));
  }

  TEST_F(RaftPersistenceTest, ReplicationBoundsLargeBatchesWithoutTruncatingExplicitRangeReads)
  {
    RaftStateManager state{_options, kDatabaseId};
    const auto store{state.load_log_store()};
    append(*store, 1, 5 << 20);
    append(*store, 1, 5 << 20);
    append(*store, 1);
    EXPECT_EQ(store->log_entries_ext(1, 4, 0)->size(), 2);
    EXPECT_EQ(store->log_entries_ext(1, 4, 64 << 20)->size(), 2);
    EXPECT_EQ(store->log_entries_ext(1, 4, 1)->size(), 1);
    EXPECT_TRUE(store->log_entries_ext(1, 4, -1)->empty());
    EXPECT_EQ(store->log_entries(1, 4)->size(), 3);
    const auto log{std::static_pointer_cast<cipple::raft::RaftLogStore>(store)};
    EXPECT_EQ(log->payload_bytes_after(0, 2), 10 << 20);
    EXPECT_EQ(log->payload_bytes_after(1, 2), 5 << 20);
    EXPECT_EQ(log->payload_bytes_after(2, 3), 1);
    EXPECT_EQ(log->payload_bytes_after(3, 3), 0);
  }

  TEST_F(RaftPersistenceTest, RejectsHolesAndDecreasingTermsBeforeServingTheTail)
  {
    {
      RaftStateManager state{_options, kDatabaseId};
      vote_for_self(state);
      const auto store{state.load_log_store()};
      append(*store, 3);
      append(*store, 4);
      append(*store, 5);
    }
    const auto db{cipple::sqlite::open(_options.database, SQLITE_OPEN_READWRITE, "open test store")};
    cipple::sqlite::execute_sql(db.get(), "UPDATE raft_log SET term = 2 WHERE idx = 2", "regress term");
    EXPECT_THROW((RaftStateManager{_options, kDatabaseId}), std::runtime_error);
    cipple::sqlite::execute_sql(db.get(), "DELETE FROM raft_log WHERE idx = 2", "remove middle index");
    EXPECT_THROW((RaftStateManager{_options, kDatabaseId}), std::runtime_error);
  }

  TEST_F(RaftPersistenceTest, CompactedPrefixRetainsOnlyItsFinalTermAcrossRestart)
  {
    {
      RaftStateManager state{_options, kDatabaseId};
      vote_for_self(state);
      const auto store{state.load_log_store()};
      append(*store, 4);
      append(*store, 5);
      ASSERT_TRUE(store->compact(2));
      EXPECT_FALSE(store->entry_at(2));
      EXPECT_EQ(store->next_slot(), 3);
      EXPECT_EQ(store->term_at(2), 5);
      EXPECT_EQ(store->log_entries_ext(2, 3, -1), nullptr);
    }
    RaftStateManager reopened{_options, kDatabaseId};
    const auto store{reopened.load_log_store()};
    EXPECT_EQ(store->last_entry()->get_term(), 5);
    EXPECT_EQ(store->term_at(1), 0);
    EXPECT_EQ(store->term_at(2), 5);
    append(*store, 6);
    EXPECT_EQ(store->term_at(2), 5);
    EXPECT_EQ(store->term_at(3), 6);
  }

  TEST_F(RaftPersistenceTest, InstalledSnapshotDiscardsConflictingSuffixAndKeepsTermAfterReopen)
  {
    {
      RaftStateManager state{_options, kDatabaseId};
      vote_for_self(state);
      const auto store{std::static_pointer_cast<cipple::raft::RaftLogStore>(state.load_log_store())};
      for (const auto term : {2, 2, 3, 4})
      {
        append(*store, term);
      }

      store->expect_snapshot(3, 5);
      ASSERT_TRUE(store->compact(3));
      EXPECT_EQ(store->start_index(), 4);
      EXPECT_EQ(store->next_slot(), 4);
      EXPECT_EQ(store->last_entry()->get_term(), 5);
    }

    RaftStateManager reopened{_options, kDatabaseId};
    const auto store{reopened.load_log_store()};
    EXPECT_EQ(store->start_index(), 4);
    EXPECT_EQ(store->next_slot(), 4);
    EXPECT_EQ(store->last_entry()->get_term(), 5);
    EXPECT_EQ(reopened.read_state()->get_term(), 6);
    EXPECT_EQ(reopened.read_state()->get_voted_for(), 1);
  }

  TEST_F(RaftPersistenceTest, InstalledSnapshotKeepsMatchingSuffix)
  {
    RaftStateManager state{_options, kDatabaseId};
    vote_for_self(state);
    const auto store{std::static_pointer_cast<cipple::raft::RaftLogStore>(state.load_log_store())};
    for (const auto term : {2, 2, 3, 4})
    {
      append(*store, term);
    }

    store->expect_snapshot(3, 3);
    ASSERT_TRUE(store->compact(3));
    EXPECT_EQ(store->start_index(), 4);
    EXPECT_EQ(store->next_slot(), 5);
    EXPECT_EQ(store->last_entry()->get_term(), 4);
  }

  TEST_F(RaftPersistenceTest, RejectsAnotherNodeIdentityInTheSameMembership)
  {
    {
      RaftStateManager state{_options, kDatabaseId};
      vote_for_self(state);
    }
    auto different{_options};
    different.node_id = 2;
    EXPECT_THROW((RaftStateManager{different, kDatabaseId}), std::runtime_error);
  }
}
