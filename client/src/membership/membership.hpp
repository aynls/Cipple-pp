#pragma once

#include <set>

#include "client.hpp"
#include "tcp/connector.hpp"

namespace cipple::client
{
  class Captain;
  class RequestChannel;

  // Owns the bootstrap and subscription transports. Expose only a fully
  // admitted session to the SDK, keeping the old transport until welcome.
  class Membership final : public std::enable_shared_from_this<Membership>
  {
  public:
    Membership(boost::asio::io_context& context, std::vector<boost::asio::ip::tcp::endpoint> endpoints,
               const ClientOptions& options, tcp::ConnectorHandlers handlers, std::shared_ptr<RequestChannel> requests);
    ~Membership() noexcept;
    void start();
    void stop() noexcept;
    boost::asio::ip::tcp::endpoint endpoint() const noexcept;

  private:
    using Endpoint = boost::asio::ip::tcp::endpoint;
    enum class Phase { kJoining, kConnecting, kMember, kDirect, kStopped };

    void join(std::shared_ptr<tcp::Session> server);
    void control(tcp::Session& session, std::unique_ptr<message::Message> msg);
    void lost_server(boost::system::error_code reason);
    void connect_member(const Endpoint& endpoint, Uuid token);
    void receive(tcp::Session& session, std::unique_ptr<message::Message> msg);
    void restart(boost::system::error_code reason, bool direct);
    void deadline();
    void clear() noexcept;

    boost::asio::io_context& _context;
    const std::vector<Endpoint> _endpoints;
    const ClientOptions _options;
    tcp::ConnectorHandlers _handlers;
    std::shared_ptr<RequestChannel> _requests;
    std::shared_ptr<tcp::Connector> _bootstrap;
    std::shared_ptr<tcp::Connector> _member;
    std::shared_ptr<tcp::Session> _server;
    std::shared_ptr<Captain> _captain;
    boost::asio::steady_timer _deadline;
    boost::asio::steady_timer _recovery;
    std::set<Endpoint> _probed;
    std::optional<Uuid> _joining;
    Uuid _token;
    Phase _phase{Phase::kJoining};
    bool _direct{false};
    bool _recovering{false};
  };
}
