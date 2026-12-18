#include <gtest/gtest.h>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include "client.hpp"
#include "protocol/cluster/not_leader_response.hpp"
#include "tcp/listener.hpp"
#include "protocol/configuration/get_request.hpp"
#include "protocol/configuration/get_response.hpp"
#include "protocol/message.hpp"
#include "protocol/subscription/subscribe_response.hpp"
#include "tcp/session.hpp"

namespace
{
  namespace asio = boost::asio;
  using namespace std::chrono_literals;
  using boost::system::error_code;
  using cipple::client::Client;
  using cipple::client::ClientError;
  using cipple::client::ClientOptions;
  using cipple::message::Message;
  using cipple::message::MessageType;
  using cipple::message::SubscribeResponse;
  using cipple::message::SubscribeStatus;
  using cipple::tcp::Session;

  class ClientLimitsTest : public testing::Test
  {
  protected:
    void start(const ClientOptions options)
    {
      _listener.async_accept([this](const error_code error, asio::ip::tcp::socket socket)
      {
        ASSERT_FALSE(error);
        _peer = Session::start(std::move(socket), [this](Session& session, std::unique_ptr<Message> message)
        {
          ++_received;
          if (message->type() == MessageType::kGetRequest && _answer_get)
          {
            EXPECT_FALSE(session.async_send(cipple::message::GetResponse{
              message->uuid(), {"app", "key", {1, std::nullopt}, std::nullopt}
            }));
          }
          if (message->type() == MessageType::kSubscribeRequest)
          {
            EXPECT_FALSE(session.async_send(SubscribeResponse{message->uuid(), _status}));
          }
        });
      });
      _client = Client::start(_io, _listener.local_endpoint(), {}, options);
    }

    template <typename Predicate>
    bool until(Predicate done)
    {
      const auto end{std::chrono::steady_clock::now() + 3s};
      while (!done() && std::chrono::steady_clock::now() < end && _io.run_one_until(end))
      {
      }
      return done();
    }

    void TearDown() override
    {
      if (_client)
      {
        _client->stop();
      }
    }

    asio::io_context _io;
    asio::ip::tcp::acceptor _listener{_io, {asio::ip::address_v4::loopback(), 0}};
    std::shared_ptr<Client> _client;
    std::shared_ptr<Session> _peer;
    SubscribeStatus _status{SubscribeStatus::kAccepted};
    int _received{0};
    bool _answer_get{false};
  };

  TEST_F(ClientLimitsTest, RedirectsOnlyRequestsAndRemembersLeaderAfterIdleClose)
  {
    using cipple::tcp::Listener;
    const asio::ip::tcp::endpoint local{asio::ip::address_v4::loopback(), 0};
    Listener follower{_io, local}, skipped{_io, local}, leader{_io, local};
    std::vector<std::shared_ptr<Session>> sessions;
    std::optional<cipple::Uuid> first;
    int registrations{0}, redirects{0}, answers{0}, leader_connections{0};
    follower.listen([&](auto socket)
    {
      sessions.push_back(Session::start(std::move(socket), [&](Session& peer, std::unique_ptr<Message> msg)
      {
        if (msg->type() == MessageType::kSubscribeRequest)
        {
          ++registrations;
          EXPECT_FALSE(peer.async_send(SubscribeResponse{msg->uuid(), SubscribeStatus::kAccepted}));
          return;
        }
        ASSERT_EQ(msg->type(), MessageType::kGetRequest);
        first = msg->uuid();
        ++redirects;
        EXPECT_FALSE(peer.async_send(cipple::message::NotLeaderResponse{*first, 42, 5}));
      }));
    });
    skipped.listen([](auto) { ADD_FAILURE() << "ignored the shard-local leader hint"; });
    leader.listen([&](auto socket)
    {
      ++leader_connections;
      sessions.push_back(Session::start(std::move(socket), [&](Session& peer, std::unique_ptr<Message> msg)
      {
        if (!answers)
        {
          EXPECT_EQ(first, msg->uuid());
        }
        EXPECT_FALSE(peer.async_send(cipple::message::GetResponse{
          msg->uuid(), {"app", "key", {1, std::nullopt}, std::nullopt}
        }));
      }));
    });
    _client = Client::start_any(_io, {follower.local_endpoint(), skipped.local_endpoint(), leader.local_endpoint()},
      {}, {.shuffle_replicas = false, .members = {{42, leader.local_endpoint()}}});
    _client->subscribe("app", "key", [](const auto&) { return true; });
    ASSERT_TRUE(until([&] { return registrations == 1; }));
    for (int i{0}; i < 2; ++i)
    {
      _client->get("app", "key", [&](const error_code error, const auto* state)
      {
        EXPECT_FALSE(error);
        EXPECT_NE(state, nullptr);
        ++answers;
      });
      ASSERT_TRUE(until([&] { return answers == i + 1; }));
      if (!i)
      {
        ASSERT_TRUE(until([&] { return !sessions.back()->is_open(); }));
      }
    }
    EXPECT_EQ(leader_connections, 2);
    EXPECT_EQ(redirects, 1);
    EXPECT_EQ(registrations, 1);
    EXPECT_EQ(_client->remote_endpoint(), follower.local_endpoint());
    _client->stop();
  }

  TEST_F(ClientLimitsTest, RejectsInvalidLimitsAtStartup)
  {
    EXPECT_THROW(ClientOptions{.request_timeout = 0s}.validate(), std::invalid_argument);
    EXPECT_THROW(ClientOptions{.connect_timeout = -1ms}.validate(), std::invalid_argument);
    EXPECT_THROW(ClientOptions{.heartbeat_interval = 0s}.validate(), std::invalid_argument);
    EXPECT_THROW(ClientOptions{.max_relay_buffer_bytes = 0}.validate(), std::invalid_argument);
    EXPECT_THROW(ClientOptions{.max_cache_bytes = 0}.validate(), std::invalid_argument);
    EXPECT_THROW(ClientOptions{.max_pending_requests = 0}.validate(), std::invalid_argument);
    EXPECT_THROW(ClientOptions{.max_pending_bytes = 0}.validate(), std::invalid_argument);
    EXPECT_THROW(ClientOptions{.max_subscriptions = 0}.validate(), std::invalid_argument);
    EXPECT_THROW(ClientOptions{.max_subscription_key_bytes = 0}.validate(), std::invalid_argument);
  }

  TEST_F(ClientLimitsTest, BoundsDesiredWatchesBeforeConnectionAndDuringBackoff)
  {
    start({.max_subscriptions = 1, .max_subscription_key_bytes = 6});
    _status = SubscribeStatus::kServerBusy;
    const auto apply{[](const auto&) { return true; }};
    int refusals{0};
    int busy{0};
    const auto refused{[&](const error_code error, const bool success)
    {
      EXPECT_EQ(error, ClientError::kSubscriptionLimit);
      EXPECT_FALSE(success);
      ++refusals;
    }};
    _client->subscribe("app", "one", apply, [](error_code, bool) { FAIL(); });
    _client->subscribe("app", "two", apply, refused);
    EXPECT_EQ(refusals, 1);
    _client->subscribe("app", "long", apply, [](error_code error, bool success)
    {
      EXPECT_EQ(error, ClientError::kSubscriptionKeyTooLong);
      EXPECT_FALSE(success);
    });
    _client->subscribe("app", "one", apply, [&](error_code error, bool success)
    {
      EXPECT_EQ(error, ClientError::kServerBusy);
      EXPECT_FALSE(success);
      ++busy;
    });
    ASSERT_TRUE(until([&] { return busy == 1; }));
    _client->subscribe("app", "two", apply, refused);
    EXPECT_EQ(refusals, 2);
    EXPECT_EQ(_received, 1);
  }

  TEST_F(ClientLimitsTest, OfflineUnsubscribeImmediatelyReturnsTheSlot)
  {
    start({.max_subscriptions = 1});
    const auto apply{[](const auto&) { return true; }};
    _client->subscribe("app", "one", apply);
    _client->unsubscribe("app", "one", {});
    bool accepted{false};
    _client->subscribe("app", "two", apply, [&](error_code error, bool success)
    {
      EXPECT_FALSE(error);
      accepted = success;
    });
    ASSERT_TRUE(until([&] { return accepted; }));
    EXPECT_EQ(_received, 1);
  }

  TEST_F(ClientLimitsTest, RestorationSkipsAWatchedKeyReplacedByAnEarlierCallback)
  {
    start({.max_pending_bytes = 128});
    _answer_get = true;
    const auto apply{[](const auto&) { return true; }};
    bool finished{false};
    _client->subscribe("app", std::string(160, 'a'), apply, [&](error_code error, bool)
    {
      EXPECT_EQ(error, asio::error::message_size);
      _client->subscribe("app", "b", apply, [&](error_code registered, bool active)
      {
        EXPECT_FALSE(registered);
        EXPECT_TRUE(active);
        _client->get("app", "key", [&](error_code result, const auto*)
        {
          EXPECT_FALSE(result);
          finished = true;
        });
      });
    });
    _client->subscribe("app", "b", apply, [](error_code, bool) { FAIL(); });
    ASSERT_TRUE(until([&] { return finished; }));
    EXPECT_EQ(_received, 2); // One replacement and the GET sent after it.
  }

  TEST_F(ClientLimitsTest, ReplacingAnInFlightWatchReleasesTheOldCallback)
  {
    start({});
    ASSERT_TRUE(until([&] { return _client->is_connected(); }));
    auto data{std::make_shared<int>(42)};
    const std::weak_ptr<int> retained{data};
    _client->subscribe("app", "key", [data](const auto&) { return *data == 42; });
    data.reset();
    ASSERT_FALSE(retained.expired());
    _client->subscribe("app", "key", [](const auto&) { return true; });
    EXPECT_TRUE(retained.expired());
  }

  TEST_F(ClientLimitsTest, CountIncludesSentRequestsAndTimeoutReturnsTheSlot)
  {
    start({.request_timeout = 250ms, .max_pending_requests = 1});
    ASSERT_TRUE(until([&] { return _client->is_connected(); }));
    bool timed_out{false};
    _client->get("app", "key", [&](error_code error, const auto*)
    {
      EXPECT_EQ(error, asio::error::timed_out);
      timed_out = true;
    });
    ASSERT_TRUE(until([&] { return _received == 1; }));
    bool rejected{false};
    _client->get("app", "second", [&](error_code error, const auto*)
    {
      EXPECT_EQ(error, ClientError::kClientBusy);
      rejected = true;
    });
    EXPECT_TRUE(rejected);
    ASSERT_TRUE(until([&] { return timed_out; }));
    _answer_get = true;
    bool done{false};
    _client->get("app", "key", [&](error_code error, const auto*) { done = !error; });
    ASSERT_TRUE(until([&] { return done; }));
    EXPECT_EQ(_received, 2);
  }

  TEST_F(ClientLimitsTest, ByteBudgetIsReleasedBeforeTheResponseCallback)
  {
    const auto size{cipple::tcp::encode_frame(cipple::message::GetRequest{cipple::Uuid::generate(), "app", "key"}).size()};
    start({.max_pending_requests = 3, .max_pending_bytes = size});
    ASSERT_TRUE(until([&] { return _client->is_connected(); }));
    _answer_get = true;
    bool done{false};
    _client->get("app", "key", [&](error_code error, const auto*)
    {
      ASSERT_FALSE(error);
      _client->get("app", "key", [&](error_code next, const auto*) { done = !next; });
    });
    error_code result;
    const auto rejected{[&](error_code error, const auto*) { result = error; }};
    _client->get("app", "key", rejected);
    EXPECT_EQ(result, ClientError::kClientBusy);
    _client->get("app", "larger", rejected);
    EXPECT_EQ(result, asio::error::message_size);
    ASSERT_TRUE(until([&] { return done; }));
    EXPECT_EQ(_received, 2);
  }

  TEST_F(ClientLimitsTest, BusyWatchesShareOneProbeAndDrainAfterCapacityReturns)
  {
    start({.max_subscriptions = 8});
    _status = SubscribeStatus::kServerBusy;
    int busy{0};
    int ready{0};
    for (int i{0}; i < 8; ++i)
    {
      _client->subscribe("app", std::to_string(i), [](const auto&) { return true; },
                         [&](const error_code error, const bool success)
      {
        if (success)
        {
          EXPECT_FALSE(error);
          ++ready;
        }
        else
        {
          EXPECT_EQ(error, ClientError::kServerBusy);
          ++busy;
        }
      });
    }
    ASSERT_TRUE(until([&] { return busy == 9; }));
    _io.run_for(120ms);
    EXPECT_EQ(_received, 9);
    EXPECT_EQ(busy, 9);
    _status = SubscribeStatus::kAccepted;
    ASSERT_TRUE(until([&] { return ready == 8; }));
    EXPECT_EQ(_received, 17);
    EXPECT_TRUE(_client->is_connected());
  }

  TEST_F(ClientLimitsTest, PendingRequestPressureDoesNotLoseDesiredWatches)
  {
    start({.max_pending_requests = 1});
    int busy{0};
    int ready{0};
    for (const auto* key : {"a", "b", "c"})
    {
      _client->subscribe("app", key, [](const auto&) { return true; },
                         [&](const error_code error, const bool success)
      {
        if (success)
        {
          ++ready;
        }
        else
        {
          EXPECT_EQ(error, ClientError::kClientBusy);
          ++busy;
        }
      });
    }
    ASSERT_TRUE(until([&] { return ready == 3; }));
    EXPECT_EQ(busy, 2);
    EXPECT_EQ(_received, 3);
  }
}
