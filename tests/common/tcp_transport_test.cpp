#include <gtest/gtest.h>
#include <boost/asio/buffer.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include "protocol/configuration/put_request.hpp"
#include "tcp/buffer_budget.hpp"
#include "tcp/connector.hpp"
#include "tcp/listener.hpp"
#include "tcp/session.hpp"

namespace
{
  namespace asio = boost::asio;
  using Socket = asio::ip::tcp::socket;
  using boost::system::error_code;
  using cipple::Uuid;
  using cipple::message::Message;
  using cipple::message::PutRequest;
  using cipple::tcp::BufferBudget;
  using cipple::tcp::Connector;
  using cipple::tcp::Session;
  using cipple::tcp::SessionLimits;
  using cipple::tcp::encode_frame;
  using namespace std::chrono_literals;

  class TcpTransportTest : public testing::Test
  {
  protected:
    template <typename Predicate>
    bool run_until(Predicate complete)
    {
      if (_io.stopped())
      {
        _io.restart();
      }
      const auto deadline{std::chrono::steady_clock::now() + 3s};
      while (!complete() && std::chrono::steady_clock::now() < deadline)
      {
        if (_io.run_one_until(deadline) == 0)
        {
          break;
        }
      }
      return complete();
    }

    void run_for(const std::chrono::milliseconds duration)
    {
      if (_io.stopped())
      {
        _io.restart();
      }
      _io.run_for(duration);
    }

    asio::io_context _io;
    asio::ip::tcp::acceptor _listener{_io, {asio::ip::address_v4::loopback(), 0}};
  };

  TEST_F(TcpTransportTest, StopsAcceptingFromTheHandlerWithoutClosingAdmittedSockets)
  {
    cipple::tcp::Listener listener{_io, {asio::ip::address_v4::loopback(), 0}};
    std::vector<Socket> admitted;
    listener.listen([&](Socket socket)
    {
      admitted.push_back(std::move(socket));
      if (admitted.size() == 2)
      {
        listener.close();
      }
    });
    EXPECT_THROW(listener.listen([](Socket) {}), std::logic_error);
    Socket first{_io}, second{_io};
    first.connect(listener.local_endpoint());
    second.connect(listener.local_endpoint());
    ASSERT_TRUE(run_until([&] { return !listener.is_open(); }));
    listener.close();
    run_for(50ms);
    ASSERT_EQ(admitted.size(), 2);
    EXPECT_TRUE(admitted[0].is_open() && admitted[1].is_open());
    EXPECT_THROW(listener.listen([](Socket) {}), std::logic_error);
  }

  TEST_F(TcpTransportTest, EchoesSplitAndCoalescedFramesAndRejectsAnOversizedFrame)
  {
    Socket peer{_io};
    peer.connect(_listener.local_endpoint());

    const auto first{encode_frame(PutRequest{Uuid::generate_v7(), "app", "key", "first"})};
    const auto second{encode_frame(PutRequest{Uuid::generate_v7(), "app", "key", "second"})};
    auto expected_echo{first};
    expected_echo.insert(expected_echo.end(), second.begin(), second.end());
    std::size_t received{0};
    std::vector<error_code> closes;
    const auto session{
      Session::start(_listener.accept(),
                     [&](Session& connection, std::unique_ptr<Message> message)
                     {
                       ++received;
                       EXPECT_FALSE(connection.async_send(*message));
                     },
                     [&](error_code reason) { closes.push_back(reason); },
                     SessionLimits{.max_frame_length = 128})
    };

    asio::write(peer, asio::buffer(first.data(), 2));
    run_for(20ms);
    EXPECT_EQ(received, 0);
    asio::write(peer, asio::buffer(first.data() + 2, 8));
    run_for(20ms);
    EXPECT_EQ(received, 0);
    asio::write(peer, asio::buffer(expected_echo.data() + 10, expected_echo.size() - 10));

    std::vector<std::uint8_t> echo(expected_echo.size());
    std::optional<error_code> echo_result;
    asio::async_read(peer, asio::buffer(echo), [&](error_code error, std::size_t) { echo_result = error; });
    ASSERT_TRUE(run_until([&] { return echo_result.has_value(); }));
    ASSERT_FALSE(*echo_result);
    EXPECT_EQ(received, 2);
    EXPECT_EQ(echo, expected_echo);

    const std::array<std::uint8_t, 4> oversized_prefix{0, 0, 0, 129};
    asio::write(peer, asio::buffer(oversized_prefix));
    ASSERT_TRUE(run_until([&] { return !closes.empty(); }));
    EXPECT_EQ(received, 2);
    session->close();
    ASSERT_EQ(closes.size(), 1);
    EXPECT_EQ(closes.front(), asio::error::message_size);
  }

  TEST_F(TcpTransportTest, RejectsInvalidPreencodedFramesWithoutConsumingCapacity)
  {
    Socket peer{_io};
    peer.connect(_listener.local_endpoint());
    const auto budget{std::make_shared<BufferBudget>(256)};
    const auto session{Session::start(_listener.accept(), [](auto&, auto) {}, {},
                                      {.max_frame_length = 80, .buffer_budget = budget})};
    const auto send{[&](std::vector<std::uint8_t> bytes)
    {
      return session->async_send(std::make_shared<const std::vector<std::uint8_t>>(std::move(bytes)));
    }};
    EXPECT_EQ(send({0, 0, 0}), asio::error::invalid_argument);
    EXPECT_EQ(send({0, 0, 0, 0}), asio::error::invalid_argument);
    EXPECT_EQ(send({0, 0, 0, 2, 1}), asio::error::invalid_argument);
    EXPECT_EQ(send({0, 0, 0, 1, 1, 1}), asio::error::invalid_argument);
    EXPECT_EQ(send({0, 0, 0, 81, 1}), asio::error::message_size);
    EXPECT_EQ(budget->used_bytes(), 0);
    EXPECT_FALSE(send(encode_frame(PutRequest{Uuid::generate_v7(), "app", "key", "value"})));
    session->close();
    run_for(100ms);
    EXPECT_EQ(budget->used_bytes(), 0);
  }

  TEST_F(TcpTransportTest, BoundsTheSendQueueAndCompletesCancelledWritesOnce)
  {
    Socket peer{_io};
    peer.connect(_listener.local_endpoint());
    const PutRequest message{Uuid::generate_v7(), "app", "key", "value"};
    std::vector<error_code> writes;
    const auto session{
      Session::start(_listener.accept(), [](Session&, std::unique_ptr<Message>)
                     {
                     }, {},
                     SessionLimits{.max_queued_bytes = 2 * encode_frame(message).size()})
    };
    const auto on_written{[&](error_code error) { writes.push_back(error); }};

    ASSERT_FALSE(session->async_send(message, on_written));
    ASSERT_FALSE(session->async_send(message, on_written));
    EXPECT_EQ(session->async_send(message, on_written), asio::error::no_buffer_space);
    session->close();
    session->close();
    EXPECT_EQ(session->async_send(message), asio::error::not_connected);
    run_for(100ms);

    ASSERT_EQ(writes.size(), 2);
    EXPECT_EQ(writes[0], asio::error::operation_aborted);
    EXPECT_EQ(writes[1], asio::error::operation_aborted);
  }

  TEST_F(TcpTransportTest, ChargesSharedWritesOnceUntilTheLastWriteCompletes)
  {
    Socket first{_io};
    Socket second{_io};
    first.connect(_listener.local_endpoint());
    second.connect(_listener.local_endpoint());
    const PutRequest message{Uuid::generate_v7(), "app", "key", "value"};
    const auto frame{cipple::tcp::encode_frame_shared(message)};
    const auto budget{std::make_shared<BufferBudget>(frame->capacity())};
    const SessionLimits limits{.max_queued_bytes = 2 * frame->size(), .buffer_budget = budget};
    const auto ignore{[](Session&, std::unique_ptr<Message>) {}};
    int drained{0};
    const auto a{Session::start(_listener.accept(), ignore, {}, limits, [] { FAIL() << "cancelled"; })};
    const auto b{Session::start(_listener.accept(), ignore, {}, limits, [&] { ++drained; })};

    ASSERT_FALSE(a->async_send(frame));
    ASSERT_FALSE(a->async_send(frame));
    EXPECT_EQ(a->async_send(frame), asio::error::no_buffer_space);
    ASSERT_FALSE(b->async_send(frame));
    EXPECT_EQ(budget->used_bytes(), frame->capacity());
    EXPECT_EQ(b->async_send(message), asio::error::no_buffer_space);
    ASSERT_FALSE(b->async_send(frame));
    EXPECT_EQ(b->queued_bytes(), 2 * frame->size());
    a->close();
    EXPECT_EQ(budget->used_bytes(), frame->capacity());
    ASSERT_TRUE(run_until([&] { return budget->used_bytes() == 0; }));
    EXPECT_EQ(b->queued_bytes(), 0u);
    EXPECT_EQ(drained, 1);

    ASSERT_FALSE(b->async_send(message));
    b->close();
    EXPECT_EQ(budget->used_bytes(), frame->capacity());
    EXPECT_TRUE(run_until([&] { return budget->used_bytes() == 0; }));
    EXPECT_EQ(drained, 1);
  }

  TEST_F(TcpTransportTest, ReservesBeforeReadingAndReleasesBeforeReplyingOrAfterCancellation)
  {
    const PutRequest message{Uuid::generate_v7(), "app", "key", "value"};
    const auto frame{encode_frame(message)};
    const auto budget{std::make_shared<BufferBudget>(frame.capacity())};
    const SessionLimits limits{.buffer_budget = budget};
    Socket first{_io};
    Socket second{_io};
    first.connect(_listener.local_endpoint());
    second.connect(_listener.local_endpoint());
    const auto ignore{[](Session&, std::unique_ptr<Message>) {}};
    std::optional<error_code> reason;
    const auto a{Session::start(_listener.accept(), ignore, {}, limits)};
    const auto b{Session::start(_listener.accept(), ignore, [&](error_code error) { reason = error; }, limits)};

    const auto prefix{asio::buffer(frame.data(), cipple::tcp::kFrameLengthPrefixSize)};
    asio::write(first, prefix);
    ASSERT_TRUE(run_until([&] { return budget->used_bytes() == frame.size() - prefix.size(); }));
    EXPECT_EQ(b->async_send(message), asio::error::no_buffer_space);
    asio::write(second, prefix);
    ASSERT_TRUE(run_until([&] { return reason.has_value(); }));
    EXPECT_EQ(*reason, asio::error::no_buffer_space);
    a->close();
    EXPECT_GT(budget->used_bytes(), 0);
    ASSERT_TRUE(run_until([&] { return budget->used_bytes() == 0; }));

    Socket third{_io};
    third.connect(_listener.local_endpoint());
    bool received{false};
    const auto c{Session::start(_listener.accept(), [&](Session& connection, std::unique_ptr<Message> decoded)
    {
      EXPECT_EQ(budget->used_bytes(), 0);
      EXPECT_FALSE(connection.async_send(*decoded));
      received = true;
    }, {}, limits)};
    asio::write(third, asio::buffer(frame));
    ASSERT_TRUE(run_until([&] { return received && budget->used_bytes() == 0; }));
    const std::array<std::uint8_t, 5> invalid{0, 0, 0, 1, 0};
    asio::write(third, asio::buffer(invalid));
    ASSERT_TRUE(run_until([&] { return !c->is_open(); }));
    EXPECT_EQ(budget->used_bytes(), 0);
  }

  TEST_F(TcpTransportTest, BacksOffWhenConnectionsAreAcceptedAndImmediatelyClosed)
  {
    const auto start{std::chrono::steady_clock::now()};
    const auto connector{Connector::start(_io, _listener.local_endpoint(), {
      .on_connected = [](std::shared_ptr<Session>) {},
      .on_message = [](Session&, std::unique_ptr<Message>) { FAIL(); },
    }, {.initial_retry_delay = 30ms, .max_retry_delay = 120ms})};

    for (int attempt{0}; attempt < 4; ++attempt)
    {
      bool closed{false};
      _listener.async_accept([&](error_code error, Socket socket)
      {
        ASSERT_FALSE(error);
        socket.close();
        closed = true;
      });
      ASSERT_TRUE(run_until([&] { return closed; }));
    }
    // Three delays of 30, 60 and 120 ms, with room for timer granularity.
    EXPECT_GE(std::chrono::steady_clock::now() - start, 180ms);
    connector->stop();
  }

  TEST_F(TcpTransportTest, ExchangesMessagesAfterReconnectAndCancelsTheNextRetry)
  {
    std::vector<std::shared_ptr<Session>> clients;
    std::vector<std::shared_ptr<Session>> servers;
    std::vector<Uuid> replies;
    std::vector<error_code> disconnects;
    const auto accept_echo{
      [&]
      {
        _listener.async_accept([&](error_code error, Socket socket)
        {
          ASSERT_FALSE(error);
          servers.push_back(Session::start(std::move(socket),
                                           [](Session& session, std::unique_ptr<Message> message)
                                           {
                                             EXPECT_FALSE(session.async_send(*message));
                                           }));
        });
      }
    };

    accept_echo();
    const auto connector{
      Connector::start(_io, _listener.local_endpoint(), {
                         .on_connected = [&](std::shared_ptr<Session> session)
                         {
                           clients.push_back(std::move(session));
                         },
                         .on_message = [&](Session&, std::unique_ptr<Message> message)
                         {
                           replies.push_back(message->uuid());
                         },
                         .on_disconnected = [&](error_code reason)
                         {
                           disconnects.push_back(reason);
                         },
                       }, {.initial_retry_delay = 20ms, .max_retry_delay = 40ms})
    };
    ASSERT_TRUE(run_until([&] { return clients.size() == 1 && servers.size() == 1; }));
    const PutRequest first{Uuid::generate_v7(), "app", "key", "before"};
    ASSERT_FALSE(clients.front()->async_send(first));
    ASSERT_TRUE(run_until([&] { return !replies.empty(); }));
    EXPECT_EQ(replies.front(), first.uuid());

    accept_echo();
    servers.front()->close();
    ASSERT_TRUE(run_until([&] { return clients.size() == 2 && servers.size() == 2; }));
    ASSERT_EQ(disconnects.size(), 1);
    EXPECT_TRUE(disconnects.front());
    EXPECT_FALSE(clients.front()->is_open());
    EXPECT_NE(clients.front(), clients.back());
    const PutRequest second{Uuid::generate_v7(), "app", "key", "after"};
    ASSERT_FALSE(clients.back()->async_send(second));
    ASSERT_TRUE(run_until([&] { return replies.size() >= 2; }));
    EXPECT_EQ(replies, (std::vector<Uuid>{first.uuid(), second.uuid()}));

    servers.back()->close();
    ASSERT_TRUE(run_until([&] { return disconnects.size() >= 2; }));
    connector->stop();
    run_for(200ms);
    EXPECT_EQ(clients.size(), 2);
    EXPECT_EQ(disconnects.size(), 2);
  }
}
