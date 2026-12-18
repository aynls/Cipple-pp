#pragma once

#include <boost/asio/ip/tcp.hpp>
#include <vector>

#include "pending_requests.hpp"
#include "tcp/connector.hpp"

namespace cipple::client
{
  // Grouped applications use this short-lived connection for leader RPCs.
  class RequestChannel final : public std::enable_shared_from_this<RequestChannel>
  {
  public:
    RequestChannel(boost::asio::io_context& context, std::vector<boost::asio::ip::tcp::endpoint> endpoints,
                   const ClientOptions& options);
    void send(const message::Message& request, message::MessageType response, PendingRequests::Handler handler);
    void stop();

  private:
    void connect();
    void check_idle();

    boost::asio::io_context& _context;
    const std::vector<boost::asio::ip::tcp::endpoint> _endpoints;
    const std::chrono::steady_clock::duration _timeout;
    std::shared_ptr<PendingRequests> _pending;
    std::shared_ptr<tcp::Connector> _connector;
    std::shared_ptr<tcp::Session> _session;
    boost::asio::steady_timer _idle;
    bool _stopped{false};
  };
}
