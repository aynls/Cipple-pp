#include "tcp/cluster_endpoint.hpp"

#include <charconv>
#include <cstdint>
#include <stdexcept>
#include <system_error>

namespace cipple::tcp
{
  bool is_unicast_ipv4(const boost::asio::ip::address& address) noexcept
  {
    if (!address.is_v4())
    {
      return false;
    }
    const auto first{address.to_v4().to_uint() >> 24};
    return first > 0 && first < 224;
  }

  boost::asio::ip::tcp::endpoint parse_cluster_endpoint(const std::string_view text)
  {
    const auto colon{text.find(':')};
    if (colon == std::string_view::npos || text.contains('\0'))
    {
      throw std::invalid_argument{"expected IPv4:port"};
    }
    boost::system::error_code error;
    const auto host{boost::asio::ip::make_address_v4(text.substr(0, colon), error)};
    if (error || !is_unicast_ipv4(host))
    {
      throw std::invalid_argument{"expected a unicast IPv4 address in " + std::string{text}};
    }
    std::uint16_t port{};
    const auto* end{text.data() + text.size()};
    const auto result{std::from_chars(text.data() + colon + 1, end, port)};
    if (result.ec != std::errc{} || result.ptr != end || !port)
    {
      throw std::invalid_argument{"expected a port in 1-65535 in " + std::string{text}};
    }
    return {host, port};
  }

  std::string format_cluster_endpoint(const boost::asio::ip::tcp::endpoint& endpoint)
  {
    return endpoint.address().to_v4().to_string() + ':' + std::to_string(endpoint.port());
  }
}
