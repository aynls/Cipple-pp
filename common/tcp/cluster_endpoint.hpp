#pragma once
#include <boost/asio/ip/tcp.hpp>

#include <string>
#include <string_view>

namespace cipple::tcp
{
  // Advertised cluster addresses are numeric IPv4. A wildcard is only valid
  // for a local listener, never for an endpoint handed to another member.
  bool is_unicast_ipv4(const boost::asio::ip::address& address) noexcept;
  boost::asio::ip::tcp::endpoint parse_cluster_endpoint(std::string_view text);
  std::string format_cluster_endpoint(const boost::asio::ip::tcp::endpoint& endpoint);
}
