#include <gtest/gtest.h>

#include <boost/asio/error.hpp>
#include <boost/asio/io_context.hpp>

#include <chrono>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "client.hpp"
#include "entity/configuration_state.hpp"
#include "raft/raft_node.hpp"
#include "server.hpp"
#include "storage/sqlite_storage.hpp"

namespace
{
  namespace asio = boost::asio;
  using boost::system::error_code;
  using cipple::Uuid;
  using cipple::client::Client;
  using cipple::entity::ConfigurationState;
  using cipple::entity::WriteCondition;
  using cipple::entity::WriteResult;
  using cipple::entity::WriteStatus;
  using cipple::raft::RaftOptions;
  using cipple::server::Server;
  using cipple::storage::SqliteStorage;

  class SingleServerTest : public testing::Test
  {
  protected:
    void SetUp() override
    {
      ASSERT_TRUE(std::filesystem::create_directory(_directory));
    }

    std::shared_ptr<Server> open_server(const std::int32_t distance = RaftOptions{}.snapshot_distance)
    {
      RaftOptions options;
      options.node_id = 1;
      options.members = {{1, "127.0.0.1:0"}};
      options.snapshot_distance = distance;
      return Server::start(_io, {asio::ip::address_v4::loopback(), 0}, _db, std::move(options));
    }

    void start_server()
    {
      _server = open_server();
    }

    void TearDown() override
    {
      _server.reset();
      std::error_code error;
      std::filesystem::remove_all(_directory, error);
      EXPECT_FALSE(error) << error.message();
    }

    template <typename Predicate>
    bool run_until(Predicate complete)
    {
      if (_io.stopped())
      {
        _io.restart();
      }
      const auto deadline{std::chrono::steady_clock::now() + std::chrono::seconds{3}};
      while (!complete() && _io.run_one_until(deadline) != 0)
      {
        if (std::chrono::steady_clock::now() >= deadline)
        {
          break;
        }
      }
      return complete();
    }

    template <typename Value, typename Send>
    std::expected<Value, error_code> request(Send send)
    {
      using Result = std::expected<Value, error_code>;
      const auto result{std::make_shared<std::optional<Result>>()};
      send([result](const error_code error, Value value)
      {
        if (error)
        {
          result->emplace(std::unexpected{error});
        }
        else
        {
          result->emplace(std::move(value));
        }
      });
      if (!run_until([&] { return result->has_value(); }))
      {
        return std::unexpected{error_code{asio::error::timed_out}};
      }
      return std::move(**result);
    }

    template <typename Send>
    std::expected<bool, error_code> written(Send send)
    {
      return request<WriteResult>(std::move(send)).transform([](const WriteResult& result)
      {
        return result.success();
      });
    }

    testing::AssertionResult reads(Client& client, const std::optional<std::string>& expected)
    {
      const auto reply{
        request<std::optional<std::string>>([&](auto done)
        {
          client.get("app", "key", [done](const error_code error, const cipple::entity::ConfigurationState* state)
          {
            done(error, state ? state->value() : std::nullopt);
          });
        })
      };
      if (!reply)
      {
        return testing::AssertionFailure() << reply.error().message();
      }
      if (*reply == expected)
      {
        return testing::AssertionSuccess();
      }
      return testing::AssertionFailure() << "expected " << testing::PrintToString(expected)
        << ", got " << testing::PrintToString(*reply);
    }

    const std::filesystem::path _directory{
      std::filesystem::temp_directory_path() / ("cipple-raft-test-" + Uuid::generate().to_string())
    };
    const std::filesystem::path _db{_directory / "node.db"};
    asio::io_context _io;
    std::shared_ptr<Server> _server;
  };

  TEST_F(SingleServerTest, RejectsDisabledLogCompaction)
  {
    EXPECT_THROW(open_server(0), std::invalid_argument);
    EXPECT_THROW(open_server(-1), std::invalid_argument);
  }

  TEST_F(SingleServerTest, WritesReadsAndPushesCommittedChanges)
  {
    start_server();
    std::vector<ConfigurationState> events;
    const auto writer{Client::start(_io, _server->local_endpoint())};
    const auto reader{Client::start(_io, _server->local_endpoint())};
    ASSERT_EQ(request<bool>([&](auto done)
    {
      reader->subscribe("app", "key", [&](const ConfigurationState& state)
      {
        events.push_back(state);
        return true;
      }, std::move(done));
    }), true);
    ASSERT_TRUE(run_until([&] { return writer->is_connected() && events.size() == 1; }));
    EXPECT_FALSE(events.front().value());
    ASSERT_TRUE(reads(*reader, std::nullopt));

    const auto uuid{Uuid::generate_v7()};
    const std::string value{"a\0b", 3};
    ASSERT_EQ(written([&](auto done) { writer->put("app", "key", value, std::move(done), {.request_id = uuid}); }), true);
    EXPECT_EQ(SqliteStorage{_db}.read_state("app", "key").value(), value);
    ASSERT_TRUE(reads(*reader, value));
    ASSERT_TRUE(run_until([&] { return events.size() == 2; }));
    EXPECT_TRUE(events.back().revision().modified());
    EXPECT_EQ(events.back().value(), value);

    ASSERT_EQ(written([&](auto done) { writer->put("other", "key", "ignored", std::move(done)); }), true);
    ASSERT_TRUE(reads(*reader, value));
    EXPECT_EQ(events.size(), 2);

    ASSERT_EQ(written([&](auto done) { writer->erase("app", "key", std::move(done)); }), true);
    ASSERT_TRUE(reads(*reader, std::nullopt));
    ASSERT_TRUE(run_until([&] { return events.size() == 3; }));
    EXPECT_FALSE(events.back().value());
    EXPECT_GT(events.back().revision().observed(), events[1].revision().observed());

    ASSERT_EQ(request<bool>([&](auto done) { reader->unsubscribe("app", "key", std::move(done)); }), true);
    ASSERT_EQ(written([&](auto done) { writer->put("app", "key", "", std::move(done)); }), true);
    ASSERT_TRUE(reads(*reader, std::string{}));
    EXPECT_EQ(events.size(), 3);

    // Reopen the file in a new server and query through a fresh connection.
    reader->stop();
    writer->stop();
    _server.reset();
    start_server();
    const auto fresh{Client::start(_io, _server->local_endpoint())};
    ASSERT_TRUE(run_until([&] { return fresh->is_connected(); }));
    EXPECT_TRUE(reads(*fresh, std::string{}));
  }

  TEST_F(SingleServerTest, RetriesRejectedCallbacksIndependentlyWithTheLatestState)
  {
    start_server();
    unsigned rejected{0};
    std::vector<std::optional<std::string>> slow;
    std::vector<std::optional<std::string>> fast;
    cipple::client::ClientHandlers handlers;
    handlers.on_rejected = [&](const ConfigurationState& state)
    {
      EXPECT_EQ(state.key(), "slow");
      ++rejected;
    };
    const auto client{Client::start(_io, _server->local_endpoint(), std::move(handlers))};
    client->subscribe("app", "slow", [&](const ConfigurationState& state)
    {
      slow.push_back(state.value());
      if (slow.size() == 1)
      {
        throw std::runtime_error{"application failed to install state"};
      }
      return slow.size() > 2;
    });
    client->subscribe("app", "fast", [&](const ConfigurationState& state)
    {
      fast.push_back(state.value());
      return true;
    });
    ASSERT_TRUE(run_until([&] { return rejected == 1 && fast.size() == 1; }));
    EXPECT_FALSE(slow.front());
    EXPECT_FALSE(fast.front());
    ASSERT_EQ(written([&](auto done) { client->put("app", "slow", "latest", std::move(done)); }), true);
    ASSERT_EQ(written([&](auto done) { client->put("app", "fast", "ready", std::move(done)); }), true);
    ASSERT_TRUE(run_until([&] { return slow.size() == 3 && fast.size() == 2; }));
    EXPECT_EQ(rejected, 2);
    EXPECT_EQ(fast.back(), "ready");
    EXPECT_EQ(slow.back(), "latest");
    EXPECT_TRUE(client->is_connected());
    client->stop();
  }

  TEST_F(SingleServerTest, CanUnsubscribeAndRegisterAgainFromInsideTheCallback)
  {
    start_server();
    const auto client{Client::start(_io, _server->local_endpoint())};
    unsigned initial{0};
    std::vector<std::optional<std::string>> replacement;
    client->subscribe("app", "key", [&](const ConfigurationState& state)
    {
      EXPECT_FALSE(state.value());
      ++initial;
      client->unsubscribe("app", "key", {});
      client->subscribe("app", "key", [&](const ConfigurationState& next)
      {
        replacement.push_back(next.value());
        return true;
      });
      return true;
    });
    ASSERT_TRUE(run_until([&] { return replacement.size() == 1; }));
    EXPECT_FALSE(replacement.front());
    ASSERT_EQ(written([&](auto done) { client->put("app", "key", "ready", std::move(done)); }), true);
    ASSERT_TRUE(run_until([&] { return replacement.size() == 2; }));
    EXPECT_EQ(replacement.back(), "ready");
    EXPECT_EQ(initial, 1);
    client->stop();
  }

  TEST_F(SingleServerTest, ReadsLatestOverwriteAfterReopen)
  {
    start_server();
    auto client{Client::start(_io, _server->local_endpoint())};
    ASSERT_TRUE(run_until([&] { return client->is_connected(); }));
    ASSERT_EQ(written([&](auto done) { client->put("app", "key", "first", std::move(done)); }), true);
    ASSERT_EQ(written([&](auto done) { client->put("app", "key", "second", std::move(done)); }), true);
    client->stop();
    _server.reset();

    start_server();
    client = Client::start(_io, _server->local_endpoint());
    ASSERT_TRUE(run_until([&] { return client->is_connected(); }));
    ASSERT_TRUE(reads(*client, "second"));
    ASSERT_EQ(written([&](auto done) { client->put("app", "key", "new", std::move(done)); }), true);
    EXPECT_TRUE(reads(*client, "new"));
  }

  TEST_F(SingleServerTest, OnlyOneWriterCanReplaceAGivenRevision)
  {
    start_server();
    const auto first{Client::start(_io, _server->local_endpoint())};
    const auto second{Client::start(_io, _server->local_endpoint())};
    ASSERT_TRUE(run_until([&] { return first->is_connected() && second->is_connected(); }));
    const auto created{request<WriteResult>([&](auto done)
    {
      first->put("app", "key", "seed", std::move(done), {.condition = WriteCondition::if_absent()});
    })};
    ASSERT_TRUE(created && created->revision());
    const auto match{WriteCondition::if_revision(*created->revision())};
    std::optional<WriteResult> left;
    std::optional<WriteResult> right;
    first->put("app", "key", "left", [&](const error_code error, const WriteResult result)
    {
      EXPECT_FALSE(error);
      left = result;
    }, {.condition = match});
    second->put("app", "key", "right", [&](const error_code error, const WriteResult result)
    {
      EXPECT_FALSE(error);
      right = result;
    }, {.condition = match});
    ASSERT_TRUE(run_until([&] { return left && right; }));
    const auto winner{left->success() ? *left : *right};
    const auto loser{left->success() ? *right : *left};
    ASSERT_TRUE(winner.revision());
    EXPECT_GT(*winner.revision(), *created->revision());
    EXPECT_EQ(loser.status(), WriteStatus::kVersionConflict);
    EXPECT_FALSE(loser.revision());
    EXPECT_TRUE(reads(*first, left->success() ? "left" : "right"));
    const auto stale{request<WriteResult>([&](auto done)
    {
      first->erase("app", "key", std::move(done), {.condition = match});
    })};
    ASSERT_TRUE(stale);
    EXPECT_EQ(stale->status(), WriteStatus::kVersionConflict);
    const auto erased{request<WriteResult>([&](auto done)
    {
      second->erase("app", "key", std::move(done), {.condition = WriteCondition::if_revision(*winner.revision())});
    })};
    ASSERT_TRUE(erased && erased->revision());
    EXPECT_GT(*erased->revision(), *winner.revision());
    EXPECT_TRUE(reads(*second, std::nullopt));
  }

  TEST_F(SingleServerTest, RejectsConflictingRequestIdsAfterReopen)
  {
    start_server();
    auto client{Client::start(_io, _server->local_endpoint())};
    ASSERT_TRUE(run_until([&] { return client->is_connected(); }));

    const auto uuid{Uuid::generate_v7()};
    const auto put{[&](std::string value)
    {
      return written([&](auto done) { client->put("app", "key", value, std::move(done), {.request_id = uuid}); });
    }};
    ASSERT_EQ(put("original"), true);
    const auto original{SqliteStorage{_db}.read_state("app", "key").revision()};
    client->stop();
    _server.reset();
    start_server();
    client = Client::start(_io, _server->local_endpoint());
    ASSERT_TRUE(run_until([&] { return client->is_connected(); }));

    EXPECT_EQ(put("original"), true);
    EXPECT_EQ(put("different"), false);
    EXPECT_TRUE(reads(*client, "original"));
    const auto current{SqliteStorage{_db}.read_state("app", "key").revision()};
    EXPECT_EQ(current.modified(), original.modified());
    EXPECT_GT(current.observed(), original.observed());
  }

  TEST_F(SingleServerTest, RejectsAnotherServerOpeningTheSameDatabase)
  {
    start_server();
    EXPECT_THROW(open_server(), std::system_error);
  }

  TEST_F(SingleServerTest, RefusesToReinitializeAMissingRaftDatabase)
  {
    start_server();
    const auto client{Client::start(_io, _server->local_endpoint())};
    ASSERT_TRUE(run_until([&] { return client->is_connected(); }));
    ASSERT_EQ(written([&](auto done) { client->put("app", "key", "kept", std::move(done)); }), true);
    client->stop();
    _server.reset();

    auto raft_db{_db};
    raft_db += ".raft";
    const auto saved{_directory / "saved.raft"};
    std::filesystem::rename(raft_db, saved);
    EXPECT_THROW(open_server(), std::runtime_error);
    std::filesystem::rename(saved, raft_db);
    start_server();
    const auto restored{Client::start(_io, _server->local_endpoint())};
    ASSERT_TRUE(run_until([&] { return restored->is_connected(); }));
    EXPECT_TRUE(reads(*restored, "kept"));
  }
}
