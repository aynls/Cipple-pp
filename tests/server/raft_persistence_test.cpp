#include <gtest/gtest.h>
#include <sqlite3.h>

#include <libnuraft/buffer.hxx>
#include <libnuraft/cluster_config.hxx>
#include <libnuraft/srv_config.hxx>
#include <libnuraft/log_entry.hxx>
#include <libnuraft/srv_state.hxx>

#include <algorithm>
#include <filesystem>
#include <limits>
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
    const boost::asio::ip::address_v4 _host{boost::asio::ip::address_v4::loopback()};
    const RaftOptions _options{
      1, {{1, {_host, 7101}}, {2, {_host, 7102}}, {3, {_host, 7103}}}, _directory / "log.db"
    };
  };

  TEST_F(RaftPersistenceTest, RequiresUniqueUnicastMembersIncludingThisNodeBeforeOpeningFiles)
  {
    auto invalid{_options};
    invalid.node_id = 4;
    EXPECT_THROW(invalid.validate(), std::invalid_argument);
    invalid.node_id = 1;
    invalid.members[1].id = 1;
    EXPECT_THROW(invalid.validate(), std::invalid_argument);
    invalid.members[1].id = 2;
    invalid.members[1].endpoint = invalid.members[0].endpoint;
    EXPECT_THROW(invalid.validate(), std::invalid_argument);
    invalid.members[1].endpoint.port(0);
    EXPECT_THROW(invalid.validate(), std::invalid_argument);
    invalid.members[1].endpoint = {boost::asio::ip::address_v4::any(), 7102};
    EXPECT_THROW((RaftStateManager{invalid, kDatabaseId}), std::invalid_argument);
    EXPECT_FALSE(std::filesystem::exists(_options.database));
    invalid.members.resize(1);
    invalid.members.front().endpoint.port(0);
    EXPECT_NO_THROW(invalid.validate());
  }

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

  TEST_F(RaftPersistenceTest, RejectsUnrelatedFilesAndDoesNotRecreateMissingIdentityOrLogTables)
  {
    using cipple::raft::bound_database_id;
    using cipple::sqlite::execute_sql;
    const auto db{cipple::sqlite::open(_options.database, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, "test")};
    execute_sql(db.get(), "PRAGMA auto_vacuum=FULL; CREATE TABLE unrelated(id INTEGER)", "create unrelated table");
    EXPECT_THROW(bound_database_id(_options), std::runtime_error);
    EXPECT_THROW((RaftStateManager{_options, kDatabaseId}), std::runtime_error);
    execute_sql(db.get(), "DROP TABLE unrelated", "return to an empty database");
    EXPECT_TRUE(cipple::sqlite::is_empty_database(db.get()));
    {
      RaftStateManager state{_options, kDatabaseId};
    }
    EXPECT_EQ(bound_database_id(_options), kDatabaseId);
    execute_sql(db.get(), "DROP TABLE raft_log", "simulate lost log table");
    EXPECT_THROW((RaftStateManager{_options, kDatabaseId}), std::runtime_error);
    EXPECT_FALSE(cipple::sqlite::Statement(db.get(), "SELECT 1 FROM sqlite_schema WHERE name='raft_log'").next());
    execute_sql(db.get(), "DELETE FROM raft_meta WHERE key='format_version'", "lose version");
    EXPECT_THROW(bound_database_id(_options), std::runtime_error);
    EXPECT_THROW((RaftStateManager{_options, 9}), std::runtime_error);
    const cipple::sqlite::Statement identity{db.get(), "SELECT value FROM raft_meta WHERE key='database_id'"};
    ASSERT_TRUE(identity.next());
    EXPECT_EQ(identity.integer(0), kDatabaseId);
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

  TEST_F(RaftPersistenceTest, ImportsOnlyACompleteContiguousPackAndRollsBackATruncatedTail)
  {
    RaftStateManager state{_options, kDatabaseId};
    const auto store{state.load_log_store()};
    auto payload{nuraft::buffer::alloc(4)};
    payload->put(static_cast<nuraft::int32>(1234));
    payload->pos(0);
    auto entry{nuraft::cs_new<nuraft::log_entry>(4, payload, nuraft::log_val_type::app_log, 123, true, 456, false)};
    store->append(entry);
    store->append(entry);
    const auto pack{store->pack(1, 2)};
    ASSERT_TRUE(pack);
    EXPECT_THROW(store->pack(1, 3), std::runtime_error);
    EXPECT_THROW(store->apply_pack(4, *pack), std::out_of_range);

    auto invalid{nuraft::buffer::alloc(4)};
    invalid->put(std::numeric_limits<nuraft::int32>::max());
    EXPECT_THROW(store->apply_pack(3, *invalid), std::runtime_error);
    auto truncated{nuraft::buffer::alloc(pack->size() - 1)};
    truncated->put_raw(pack->data_begin(), truncated->size());
    EXPECT_THROW(store->apply_pack(3, *truncated), std::runtime_error);
    auto trailing{nuraft::buffer::alloc(pack->size() + 1)};
    trailing->put_raw(pack->data_begin(), pack->size());
    trailing->put(static_cast<nuraft::byte>(0));
    EXPECT_THROW(store->apply_pack(3, *trailing), std::runtime_error);
    EXPECT_EQ(store->next_slot(), 3);

    store->apply_pack(3, *pack);
    EXPECT_EQ(store->next_slot(), 5);
    for (const auto index : {3, 4})
    {
      auto copied{store->entry_at(index)};
      ASSERT_TRUE(copied);
      EXPECT_EQ(copied->get_term(), 4);
      EXPECT_EQ(copied->get_timestamp(), 123);
      EXPECT_TRUE(copied->has_crc32());
      EXPECT_EQ(copied->get_crc32(), 456);
      EXPECT_EQ(copied->get_buf().get_int(), 1234);
    }
    store->compact(2);
    EXPECT_THROW(store->apply_pack(2, *pack), std::out_of_range);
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

  TEST_F(RaftPersistenceTest, PersistsOneCanonicalMembershipAndRejectsReassignedEndpoints)
  {
    {
      RaftStateManager state{_options, kDatabaseId};
      const auto config{state.load_config()};
      config->get_servers().reverse();
      state.save_config(*config);
    }
    auto reordered{_options};
    std::ranges::reverse(reordered.members);
    {
      RaftStateManager reopened{reordered, kDatabaseId};
      const auto config{reopened.load_config()};
      ASSERT_EQ(config->get_servers().size(), 3u);
      EXPECT_EQ(config->get_servers().front()->get_id(), 1);
      config->get_servers().pop_front();
      EXPECT_THROW(reopened.save_config(*config), std::runtime_error);
      EXPECT_EQ(reopened.load_config()->get_servers().size(), 3u);
    }
    std::swap(reordered.members[0].endpoint, reordered.members[1].endpoint);
    EXPECT_THROW((RaftStateManager{reordered, kDatabaseId}), std::runtime_error);
    EXPECT_NO_THROW((RaftStateManager{_options, kDatabaseId}));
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
