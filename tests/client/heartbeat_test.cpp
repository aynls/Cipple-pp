#include <gtest/gtest.h>

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <chrono>
#include <memory>
#include <stdexcept>
#include <utility>

#include "client.hpp"
#include "protocol/heartbeat/heartbeat_response.hpp"
#include "protocol/message_type.hpp"
#include "protocol/subscription/subscribe_response.hpp"
#include "protocol/subscription/unsubscribe_response.hpp"
#include "tcp/session.hpp"

namespace
{
  using namespace std::chrono_literals;
  namespace asio = boost::asio;
  using boost::system::error_code;
  using cipple::client::Client;
  using cipple::message::Message;
  using cipple::message::MessageType;
  using cipple::tcp::Session;

  class HeartbeatTest : public testing::Test
  {
  protected:
    void listen()
    {
      _listener.async_accept([this](const error_code error, asio::ip::tcp::socket socket)
      {
        ASSERT_FALSE(error);
        ++_connections;
        _peer = Session::start(std::move(socket), [this](Session& peer, std::unique_ptr<Message> message)
        {
          if (message->type() == MessageType::kHeartbeatRequest)
          {
            ++_heartbeats;
            if (_respond)
            {
              EXPECT_FALSE(peer.async_send(cipple::message::HeartbeatResponse{message->uuid(), true}));
            }
          }
          else if (message->type() == MessageType::kSubscribeRequest)
          {
            EXPECT_FALSE(peer.async_send(cipple::message::SubscribeResponse{
              message->uuid(), cipple::message::SubscribeStatus::kAccepted
            }));
          }
          else if (message->type() == MessageType::kUnsubscribeRequest && _respond && !_ignore_unsubscribe)
          {
            EXPECT_FALSE(peer.async_send(cipple::message::UnsubscribeResponse{message->uuid(), true}));
          }
        });
        listen();
      });
    }

    void start(const std::chrono::milliseconds request_timeout = 10s)
    {
      listen();
      _client = Client::start_any(_io, {_listener.local_endpoint()}, {},
                                  {.request_timeout = request_timeout, .heartbeat_interval = 150ms});
      for (const auto key : {"one", "two"})
      {
        _client->subscribe("app", key, [](const auto&) { return true; }, [this](error_code error, bool active)
        {
          EXPECT_FALSE(error);
          EXPECT_TRUE(active);
          ++_registrations;
        });
      }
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

    asio::io_context _io;
    asio::ip::tcp::acceptor _listener{_io, {asio::ip::address_v4::loopback(), 0}};
    std::shared_ptr<Session> _peer;
    std::shared_ptr<Client> _client;
    int _connections{0};
    int _registrations{0};
    int _heartbeats{0};
    bool _respond{true};
    bool _ignore_unsubscribe{false};
  };

  TEST_F(HeartbeatTest, TrafficPostponesOneSharedHeartbeatForAllWatches)
  {
    start();
    ASSERT_TRUE(until([&] { return _registrations == 2; }));
    for (int i{0}; i < 10; ++i)
    {
      _client->unsubscribe("app", "unused", {});
      _io.run_for(40ms);
    }
    EXPECT_EQ(_heartbeats, 0);
    ASSERT_TRUE(until([&] { return _heartbeats >= 2; }));
    EXPECT_EQ(_connections, 1);
    EXPECT_EQ(_registrations, 2);
    _client->stop();
  }

  TEST_F(HeartbeatTest, ReconnectsAndRestoresWatchesEvenWhenOutboundTrafficContinues)
  {
    start();
    ASSERT_TRUE(until([&] { return _registrations == 2; }));
    _respond = false;
    for (int i{0}; i < 40 && _connections == 1; ++i)
    {
      if (_client->is_connected())
      {
        _client->unsubscribe("app", "unused", {});
      }
      _io.run_for(40ms);
    }
    EXPECT_EQ(_heartbeats, 0);
    EXPECT_EQ(_connections, 2);
    _respond = true;
    EXPECT_TRUE(until([&] { return _registrations == 4; }));
    _client->stop();
  }

  TEST_F(HeartbeatTest, UnconfirmedUnsubscribeReleasesTheOldSessionAndRestoresOnlyRemainingWatches)
  {
    start(350ms);
    ASSERT_TRUE(until([&] { return _registrations == 2; }));
    _ignore_unsubscribe = true;
    bool timed_out{false};
    _client->unsubscribe("app", "one", [&](const error_code error, const bool success)
    {
      EXPECT_EQ(error, asio::error::timed_out);
      EXPECT_FALSE(success);
      timed_out = true;
    });
    ASSERT_TRUE(until([&] { return timed_out; }));
    EXPECT_GT(_heartbeats, 0);
    ASSERT_TRUE(until([&] { return _connections == 2 && _registrations == 3; }));
    _io.run_for(200ms);
    EXPECT_EQ(_registrations, 3);
    _client->stop();
  }

  TEST_F(HeartbeatTest, SurvivesOneMissedReplyButReconnectsToASilentServer)
  {
    start();
    ASSERT_TRUE(until([&] { return _registrations == 2; }));
    _respond = false;
    ASSERT_TRUE(until([&] { return _heartbeats == 2; }));
    EXPECT_EQ(_connections, 1);
    ASSERT_TRUE(until([&] { return _connections == 2; }));
    _respond = true;
    EXPECT_TRUE(until([&] { return _registrations == 4; }));
    _client->stop();
  }
}
