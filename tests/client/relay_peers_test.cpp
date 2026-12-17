#include <gtest/gtest.h>

#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>

#include <array>
#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "protocol/frame_codec.hpp"
#include "protocol/subscription/relay_messages.hpp"
#include "subscription/relay_peers.hpp"

namespace
{
  namespace asio = boost::asio;
  using namespace std::chrono_literals;
  using boost::system::error_code;
  using cipple::Uuid;
  using cipple::client::RelayPeers;
  using Socket = asio::ip::tcp::socket;

  class RelayPeersTest : public testing::Test
  {
  protected:
    void route(Socket& captain, const std::string& key)
    {
      _token = Uuid::generate();
      const auto hello{cipple::tcp::encode_frame(cipple::message::RelayHello{_token})};
      std::vector<std::uint8_t> received(hello.size());
      bool done{false};
      _listener.async_accept(captain, [&](const error_code error)
      {
        ASSERT_FALSE(error);
        asio::async_read(captain, asio::buffer(received), [&](const error_code result, std::size_t)
        {
          EXPECT_FALSE(result);
          done = true;
        });
      });
      _peers->track({"app", key}, true);
      _peers->route({_token, "app", key, "127.0.0.1", _listener.local_endpoint().port()});
      ASSERT_TRUE(until(done));
      ASSERT_EQ(received, hello);
    }

    bool until(const bool& done)
    {
      if (_io.stopped())
      {
        _io.restart();
      }
      const auto deadline{std::chrono::steady_clock::now() + 1s};
      while (!done && _io.run_one_until(deadline) && std::chrono::steady_clock::now() < deadline)
      {
      }
      return done;
    }

    void expect_closed(Socket& socket)
    {
      std::array<char, 1> byte{};
      bool closed{false};
      socket.async_read_some(asio::buffer(byte), [&](const error_code error, std::size_t)
      {
        EXPECT_TRUE(error == asio::error::eof || error == asio::error::connection_reset) << error;
        closed = true;
      });
      ASSERT_TRUE(until(closed));
    }

    Uuid _token{};
    bool _delivered{false};
    asio::io_context _io;
    asio::ip::tcp::acceptor _listener{_io, {asio::ip::address_v4::loopback(), 0}};
    std::shared_ptr<RelayPeers> _peers{std::make_shared<RelayPeers>(
      _io, std::weak_ptr<cipple::tcp::Session>{}, [this](const auto&) { _delivered = true; }, 128)};
  };

  TEST_F(RelayPeersTest, ReplacesThePreviousCaptainForTheSameTopic)
  {
    Socket first{_io}, second{_io};
    ASSERT_NO_FATAL_FAILURE(route(first, "key"));
    ASSERT_NO_FATAL_FAILURE(route(second, "key"));
    ASSERT_NO_FATAL_FAILURE(expect_closed(first));
    _peers->track({"app", "key"}, false);
    ASSERT_NO_FATAL_FAILURE(expect_closed(second));
  }

  TEST_F(RelayPeersTest, BoundsPartialFramesAcrossDifferentPeersAndReusesReleasedSpace)
  {
    Socket first{_io}, second{_io}, third{_io};
    ASSERT_NO_FATAL_FAILURE(route(first, "one"));
    ASSERT_NO_FATAL_FAILURE(route(second, "two"));
    const std::array<std::uint8_t, 4> prefix{0, 0, 0, 96};
    asio::write(first, asio::buffer(prefix));
    _io.run_for(50ms);
    asio::write(second, asio::buffer(prefix));
    ASSERT_NO_FATAL_FAILURE(expect_closed(second));
    _peers->track({"app", "one"}, false);
    ASSERT_NO_FATAL_FAILURE(expect_closed(first));
    ASSERT_NO_FATAL_FAILURE(route(third, "three"));
    const auto status{cipple::tcp::encode_frame(cipple::message::RelayStatus{_token, true})};
    const auto dispatch{cipple::tcp::encode_frame(cipple::message::DispatchRequest{
      Uuid::generate(), {"app", "three", {9, 9}, std::string(48, 'x')}
    })};
    asio::write(third, asio::buffer(status));
    asio::write(third, asio::buffer(dispatch));
    EXPECT_TRUE(until(_delivered));
  }
}
