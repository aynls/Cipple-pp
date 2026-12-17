#include <cipple/client.hpp>

#include <boost/asio/io_context.hpp>

#include <charconv>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <string_view>

int main(const int argc, char** argv)
{
  namespace asio = boost::asio;
  using namespace std::chrono_literals;
  using cipple::client::Client;
  using cipple::client::ClientError;

  const std::string_view input{argc == 2 ? argv[1] : ""};
  std::uint16_t port{};
  const auto end{input.data() + input.size()};
  const auto parsed{std::from_chars(input.data(), end, port)};
  if (parsed.ec != std::errc{} || parsed.ptr != end || !port)
  {
    std::cerr << "Usage: read_feature PORT\n";
    return 2;
  }

  asio::io_context io;
  const auto client{Client::start(io, {asio::ip::address_v4::loopback(), port})};
  asio::steady_timer deadline{io, 10s};
  int result{1};
  deadline.async_wait([&](const boost::system::error_code error)
  {
    if (!error)
    {
      std::cerr << "Timed out waiting for demo/feature\n";
      client->stop();
    }
  });

  // A watch can be registered before the connection is established. This
  // example reads just the first state. A long-lived application keeps watching.
  client->subscribe("demo", "feature", [&](const cipple::entity::ConfigurationState& state)
  {
    std::cout << (state.value() ? std::string_view{*state.value()} : "<absent>") << '\n';
    result = 0;
    deadline.cancel();
    client->stop();
    return true;
  }, [&](const boost::system::error_code error, bool)
  {
    if (error && error != ClientError::kServerBusy && error != ClientError::kClientBusy)
    {
      std::cerr << error.message() << '\n';
      deadline.cancel();
      client->stop();
    }
  });
  io.run();
  return result;
}
