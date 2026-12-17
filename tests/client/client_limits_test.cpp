#include <gtest/gtest.h>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include "client.hpp"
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
          if (message->type() == MessageType::kSubscribeRequest)
          {
            EXPECT_FALSE(session.async_send(SubscribeResponse{message->uuid(), _status}));
          }
        });
      });
      _client = Client::start_any(_io, {_listener.local_endpoint()}, {}, options);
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
  };

  TEST_F(ClientLimitsTest, RejectsInvalidLimitsAtStartup)
  {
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
}
