#include <gtest/gtest.h>

#include <boost/asio/error.hpp>
#include <boost/asio/io_context.hpp>

#include <array>
#include <chrono>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "client.hpp"
#include "entity/configuration_state.hpp"
#include "protocol/configuration/get_request.hpp"
#include "protocol/configuration/put_request.hpp"
#include "protocol/frame_codec.hpp"
#include "protocol/subscription/dispatch_request.hpp"
#include "protocol/subscription/subscribe_response.hpp"
#include "raft/configuration_machine.hpp"
#include "raft/raft_node.hpp"
#include "raft/raft_options.hpp"
#include "server.hpp"
#include "storage/sqlite_storage.hpp"
#include "subscription/subscription_hub.hpp"
#include "tcp/session.hpp"

namespace
{
  namespace asio = boost::asio;
  using boost::system::error_code;
  using cipple::Uuid;
  using cipple::client::Client;
  using cipple::client::ClientError;
  using cipple::entity::ConfigurationState;
  using cipple::entity::WriteCondition;
  using cipple::entity::WriteResult;
  using cipple::entity::WriteStatus;
  using cipple::raft::RaftOptions;
  using cipple::server::Server;
  using cipple::server::ServerLimits;
  using cipple::storage::SqliteStorage;

  class SingleServerTest : public testing::Test
  {
  protected:
    void SetUp() override
    {
      ASSERT_TRUE(std::filesystem::create_directory(_directory));
    }

    std::shared_ptr<Server> open_server(const std::int32_t distance = RaftOptions{}.snapshot_distance,
                                        const ServerLimits limits = {})
    {
      RaftOptions options;
      options.node_id = 1;
      options.members = {{1, {asio::ip::address_v4::loopback(), 0}}};
      options.snapshot_distance = distance;
      return Server::start(_io, {asio::ip::address_v4::loopback(), 0}, _db, std::move(options), {}, limits);
    }

    void start_server(const ServerLimits limits = {})
    {
      _server = open_server(RaftOptions{}.snapshot_distance, limits);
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

  TEST_F(SingleServerTest, RejectsInvalidLimitsBeforeOpeningTheDatabase)
  {
    EXPECT_THROW(start_server({.max_connections = 0}), std::invalid_argument);
    EXPECT_THROW(start_server({.max_subscriptions_per_connection = 0}), std::invalid_argument);
    EXPECT_THROW(start_server({.max_subscriptions = 0}), std::invalid_argument);
    EXPECT_THROW(start_server({.max_subscription_key_bytes = 0}), std::invalid_argument);
    EXPECT_THROW(start_server({.max_buffer_bytes = 0}), std::invalid_argument);
    EXPECT_THROW(start_server({.idle_timeout = std::chrono::milliseconds{0}}), std::invalid_argument);
    EXPECT_FALSE(std::filesystem::exists(_db));
  }

  TEST_F(SingleServerTest, GroupSharesOneSubscriptionAndRoutesMemberRequestsToServer)
  {
    start_server({.max_subscriptions = 1});
    const auto endpoint{_server->local_endpoint()};
    const auto captain{Client::start(_io, endpoint, {}, {.relay_port = 0})};
    int local{0};
    captain->subscribe("app", "key", [&](const ConfigurationState&) { ++local; return true; });
    ASSERT_TRUE(run_until([&] { return local == 1; }));
    const auto member{Client::start(_io, endpoint, {}, {.relay_member = true})};
    std::vector<std::optional<std::string>> states;
    member->subscribe("app", "key", [&](const ConfigurationState& state)
    {
      states.push_back(state.value());
      return true;
    });
    ASSERT_TRUE(run_until([&] { return states.size() == 1; }));
    EXPECT_EQ(member->remote_endpoint(), captain->remote_endpoint());
    EXPECT_NE(member->remote_endpoint(), endpoint);
    ASSERT_EQ(written([&](auto done) { member->put("app", "key", "value", std::move(done)); }), true);
    ASSERT_TRUE(reads(*member, "value"));
    ASSERT_TRUE(run_until([&] { return states.size() == 2 && local == 2; }));
    EXPECT_EQ(states.back(), "value");
    ASSERT_EQ(written([&](auto done) { member->erase("app", "key", std::move(done)); }), true);
    ASSERT_TRUE(run_until([&] { return states.size() == 3 && local == 3; }));
    EXPECT_FALSE(states.back());
    captain->stop();
    ASSERT_TRUE(run_until([&] { return member->remote_endpoint() == endpoint; }));
    ASSERT_EQ(written([&](auto done) { member->put("app", "key", "new", std::move(done)); }), true);
    ASSERT_TRUE(run_until([&] { return states.size() == 4; }));
    EXPECT_EQ(states.back(), "new");
    member->stop();
  }

  TEST_F(SingleServerTest, ConcurrentReadsDoNotForceAReconnectOrLoseTheSubscription)
  {
    start_server();
    int connections{0};
    int deliveries{0};
    const auto client{Client::start(_io, _server->local_endpoint(), {.on_connected = [&] { ++connections; }})};
    client->subscribe("app", "key", [&](const ConfigurationState&)
    {
      ++deliveries;
      return true;
    });
    ASSERT_TRUE(run_until([&] { return deliveries == 1; }));
    constexpr int count{32};
    int completed{0};
    for (int i{0}; i < count; ++i)
    {
      client->get("app", "key", [&](const error_code error, const ConfigurationState* state)
      {
        EXPECT_FALSE(error);
        EXPECT_TRUE(state && !state->value());
        ++completed;
      });
    }
    ASSERT_TRUE(run_until([&] { return completed == count || connections > 1; }));
    EXPECT_EQ(completed, count);
    EXPECT_EQ(connections, 1);
    EXPECT_EQ(deliveries, 1);
    client->stop();
  }

  TEST_F(SingleServerTest, HeldRepliesPauseTheWorkerUntilReleasedOrStopped)
  {
    using namespace std::chrono_literals;
    using cipple::raft::ConfigurationMachine;
    using cipple::raft::Response;
    const RaftOptions options{1, {{1, {asio::ip::address_v4::loopback(), 0}}}, _directory / "log.db"};
    const auto machine{std::make_shared<ConfigurationMachine>(_db, ConfigurationMachine::AppliedHandler{})};
    cipple::raft::RaftNode node{options, machine};
    const auto submit{[&](const auto& command)
    {
      const auto done{std::make_shared<std::promise<Response>>()};
      auto reply{done->get_future()};
      EXPECT_TRUE(node.submit(cipple::tcp::encode_body(command), [done](Response result)
      {
        done->set_value(std::move(result));
      }));
      return reply;
    }};
    const auto get{[&] { return submit(cipple::message::GetRequest{Uuid::generate(), "app", "key"}); }};
    constexpr std::size_t size{13u << 20};
    auto put{submit(cipple::message::PutRequest{Uuid::generate_v7(), "app", "key", std::string(size, 'x')})};
    ASSERT_EQ(put.wait_for(4s), std::future_status::ready);
    ASSERT_TRUE(put.get());

    // Four replies leave less room than one maximum frame in the 64 MiB window.
    std::vector<Response> held;
    for (int i{0}; i < 4; ++i)
    {
      auto reply{get()};
      ASSERT_EQ(reply.wait_for(4s), std::future_status::ready);
      held.push_back(reply.get());
      ASSERT_TRUE(held.back());
      ASSERT_GT(held.back()->size(), size);
    }
    auto queued{get()};
    EXPECT_EQ(queued.wait_for(150ms), std::future_status::timeout);
    held.pop_back();
    ASSERT_EQ(queued.wait_for(4s), std::future_status::ready);
    held.push_back(queued.get());
    ASSERT_TRUE(held.back());

    auto cancelled{get()};
    node.stop();
    ASSERT_EQ(cancelled.wait_for(0s), std::future_status::ready);
    EXPECT_FALSE(cancelled.get());
    node.stop();
    EXPECT_FALSE(node.submit({}, {}));
  }

  TEST_F(SingleServerTest, ReplacesAtCapacityAndRejectsOnlyTheNewWatch)
  {
    start_server({.max_subscriptions_per_connection = 1, .max_subscriptions = 1, .max_subscription_key_bytes = 6});
    int connections{0};
    int deliveries{0};
    const auto client{Client::start(_io, _server->local_endpoint(), {.on_connected = [&] { ++connections; }})};
    const auto subscribe{[&](const std::string& key)
    {
      return request<bool>([&](auto done)
      {
        client->subscribe("app", key, [&](const ConfigurationState&)
        {
          ++deliveries;
          return true;
        }, std::move(done));
      });
    }};
    ASSERT_EQ(subscribe("one"), true);
    ASSERT_TRUE(run_until([&] { return deliveries == 1; }));
    ASSERT_EQ(subscribe("one"), true);
    ASSERT_TRUE(run_until([&] { return deliveries == 2; }));
    const auto refused{subscribe("two")};
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error(), ClientError::kSubscriptionLimit);
    const auto oversized{subscribe("four")};
    ASSERT_FALSE(oversized);
    EXPECT_EQ(oversized.error(), ClientError::kSubscriptionKeyTooLong);
    ASSERT_EQ(written([&](auto done) { client->put("app", "four", "unwatched", std::move(done)); }), true);
    EXPECT_EQ(SqliteStorage{_db}.read_state("app", "four").value(), "unwatched");
    ASSERT_EQ(written([&](auto done) { client->put("app", "one", "new", std::move(done)); }), true);
    ASSERT_TRUE(run_until([&] { return deliveries == 3; }));
    ASSERT_EQ(request<bool>([&](auto done) { client->unsubscribe("app", "one", std::move(done)); }), true);
    ASSERT_EQ(subscribe("two"), true);
    ASSERT_TRUE(run_until([&] { return deliveries == 4; }));
    EXPECT_EQ(connections, 1);
  }

  TEST_F(SingleServerTest, RetriesOnlyTheBusyWatchAndReleasesCapacityOnDisconnect)
  {
    start_server({.max_subscriptions = 2});
    const auto holder{Client::start(_io, _server->local_endpoint())};
    const auto accept{[](const ConfigurationState&) { return true; }};
    ASSERT_EQ(request<bool>([&](auto done) { holder->subscribe("app", "shared", accept, std::move(done)); }), true);

    int connections{0};
    int existing{0};
    int restored{0};
    std::vector<error_code> results;
    const auto client{Client::start(_io, _server->local_endpoint(), {.on_connected = [&] { ++connections; }})};
    ASSERT_EQ(request<bool>([&](auto done)
    {
      client->subscribe("app", "shared", [&](const ConfigurationState&)
      {
        ++existing;
        return true;
      }, std::move(done));
    }), true);
    client->subscribe("app", "waiting", [&](const ConfigurationState&)
    {
      ++restored;
      return true;
    }, [&](const error_code error, const bool success)
    {
      EXPECT_EQ(success, !error);
      results.push_back(error);
    });
    ASSERT_TRUE(run_until([&] { return !results.empty() && existing == 1; }));
    ASSERT_EQ(results.front(), ClientError::kServerBusy);
    ASSERT_EQ(written([&](auto done) { client->put("app", "shared", "new", std::move(done)); }), true);
    ASSERT_TRUE(run_until([&] { return existing == 2; }));
    EXPECT_EQ(restored, 0);
    holder->stop();
    ASSERT_TRUE(run_until([&] { return restored == 1; }));
    EXPECT_FALSE(results.back());
    EXPECT_EQ(existing, 2);
    EXPECT_EQ(connections, 1);
  }

  TEST_F(SingleServerTest, UnsubscribingDuringBackoffCancelsTheRegistration)
  {
    start_server({.max_subscriptions = 1});
    const auto client{Client::start(_io, _server->local_endpoint())};
    const auto accept{[](const ConfigurationState&) { return true; }};
    ASSERT_EQ(request<bool>([&](auto done) { client->subscribe("app", "one", accept, std::move(done)); }), true);
    int registrations{0};
    client->subscribe("app", "two", accept, [&](const error_code error, const bool success)
    {
      EXPECT_FALSE(success);
      EXPECT_EQ(error, ClientError::kServerBusy);
      ++registrations;
    });
    ASSERT_TRUE(run_until([&] { return registrations == 1; }));
    for (const auto key : {"two", "one"})
    {
      ASSERT_EQ(request<bool>([&](auto done) { client->unsubscribe("app", key, std::move(done)); }), true);
    }
    _io.run_for(std::chrono::milliseconds{400});
    EXPECT_EQ(registrations, 1);
    ASSERT_EQ(request<bool>([&](auto done) { client->subscribe("app", "three", accept, std::move(done)); }), true);
  }

  TEST_F(SingleServerTest, IdleDeadlineReleasesBothSlotsAndKeepsActiveSessions)
  {
    using namespace std::chrono_literals;
    start_server({.max_connections = 2, .max_subscriptions = 2, .idle_timeout = 700ms});
    int alive_connections{0};
    bool expired{false};
    const auto active{Client::start_any(_io, {_server->local_endpoint()},
                                        {.on_connected = [&] { ++alive_connections; }}, {.heartbeat_interval = 100ms})};
    const auto quiet{Client::start(_io, _server->local_endpoint(),
                                    {.on_disconnected = [&](const error_code) { expired = true; }})};
    const auto subscribe{[&](const auto& connection)
    {
      return request<bool>([&](auto done)
      {
        connection->subscribe("app", "key", [](const auto&) { return true; }, std::move(done));
      });
    }};
    ASSERT_EQ(subscribe(active), true);
    ASSERT_EQ(subscribe(quiet), true);
    ASSERT_TRUE(run_until([&] { return expired; }));
    quiet->stop();
    const auto replacement{Client::start(_io, _server->local_endpoint())};
    ASSERT_EQ(subscribe(replacement), true);
    EXPECT_EQ(alive_connections, 1);
    EXPECT_TRUE(active->is_connected());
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

  TEST_F(SingleServerTest, InitialSubscriptionsCanExceedTheSocketQueueWithoutReconnecting)
  {
    start_server();
    constexpr int keys{4};
    constexpr std::size_t size{8u << 20};
    const auto writer{Client::start(_io, _server->local_endpoint())};
    ASSERT_TRUE(run_until([&] { return writer->is_connected(); }));
    for (int i{0}; i < keys; ++i)
    {
      ASSERT_EQ(written([&](auto done)
      {
        writer->put("app", std::to_string(i), std::string(size, static_cast<char>('a' + i)), std::move(done));
      }), true);
    }
    writer->stop();

    int connections{0};
    int delivered{0};
    const auto reader{Client::start(_io, _server->local_endpoint(), {.on_connected = [&] { ++connections; }})};
    for (int i{0}; i < keys; ++i)
    {
      reader->subscribe("app", std::to_string(i), [&, i](const ConfigurationState& state)
      {
        EXPECT_EQ(state.key(), std::to_string(i));
        EXPECT_TRUE(state.value() && state.value()->size() == size && state.value()->front() == 'a' + i);
        ++delivered;
        return true;
      });
    }
    EXPECT_TRUE(run_until([&] { return delivered == keys || connections > 1; }));
    EXPECT_EQ(delivered, keys);
    EXPECT_EQ(connections, 1);
    reader->stop();
  }

  TEST_F(SingleServerTest, DrainingOneConnectionRechecksDeferredKeysAndHonorsUnsubscribe)
  {
    using cipple::message::DispatchRequest;
    using cipple::message::SubscribeStatus;
    using cipple::tcp::Session;
    SqliteStorage database{_db};
    const auto put{[&](const std::int64_t index, const std::string& key, const std::string& value)
    {
      constexpr std::int64_t now{1'700'000'000'000};
      const std::array<std::uint8_t, 32> hash{};
      EXPECT_TRUE(database.apply_raft_mutation({Uuid::generate_v7(now), "app", key, value},
                                              hash, {index, now}).data_changed);
    }};
    put(1, "a", std::string(180, 'a'));
    put(2, "b", std::string(180, 'b'));
    cipple::subscription::SubscriptionHub watches{
      [&database](const auto& key) { return database.read_state(key.first, key.second); },
      {1, 10, 10, 512, 512, std::chrono::seconds{15}}};
    asio::ip::tcp::acceptor listener{_io, {asio::ip::address_v4::loopback(), 0}};
    asio::ip::tcp::socket peer{_io};
    peer.connect(listener.local_endpoint());
    const auto sender{Session::start(listener.accept(), [](auto&, auto) {}, {}, {}, [&] { watches.resume(1); })};
    watches.attach(1, sender);
    for (const auto key : {"a", "b", "c"})
    {
      ASSERT_EQ(watches.subscribe(1, {"app", key}, {}), SubscribeStatus::kAccepted);
    }
    // Hold the write completion in the event loop. Only the first key fits.
    watches.dispatch_ready();
    EXPECT_GT(sender->queued_bytes(), 180u);
    EXPECT_LE(sender->queued_bytes(), 256u);
    EXPECT_FALSE(watches.has_ready());
    put(3, "b", "changed");
    watches.wake({"app", "b"});
    watches.dispatch_ready();
    watches.unsubscribe(1, {"app", "c"});
    EXPECT_FALSE(watches.has_ready());

    std::vector<ConfigurationState> received;
    const auto reader{Session::start(std::move(peer), [&](auto&, auto message)
    {
      const auto* dispatch{dynamic_cast<const DispatchRequest*>(message.get())};
      ASSERT_NE(dispatch, nullptr);
      received.push_back(dispatch->state());
    })};
    ASSERT_TRUE(run_until([&] { return watches.has_ready(); }));
    watches.dispatch_ready();
    const DispatchRequest latest{Uuid::generate(), database.read_state("app", "b")};
    EXPECT_EQ(sender->queued_bytes(), cipple::tcp::encode_frame(latest).size());
    ASSERT_TRUE(run_until([&] { return received.size() == 2; }));
    EXPECT_EQ(received.front().key(), "a");
    EXPECT_EQ(received.back(), latest.state());
    watches.stop();
    reader->close();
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
