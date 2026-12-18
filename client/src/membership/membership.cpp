#include "membership.hpp"

#include <algorithm>
#include <utility>

#include "captain.hpp"
#include "protocol/membership/messages.hpp"

namespace cipple::client
{
  namespace asio = boost::asio;
  using boost::system::error_code;
  using message::MessageType;
  using namespace std::chrono_literals;

  Membership::Membership(asio::io_context& context, std::vector<Endpoint> endpoints, const ClientOptions& options,
                         tcp::ConnectorHandlers handlers, std::shared_ptr<RequestChannel> requests)
    : _context{context}, _endpoints{std::move(endpoints)}, _options{options}, _handlers{std::move(handlers)}
      , _requests{std::move(requests)}, _deadline{context}, _recovery{context}
  {
  }

  Membership::~Membership() noexcept
  {
    stop();
  }

  void Membership::start()
  {
    const auto weak{weak_from_this()};
    _bootstrap = tcp::Connector::start_any(_context, _endpoints, {
      .on_connected = [weak](std::shared_ptr<tcp::Session> session)
      {
        if (const auto self{weak.lock()})
        {
          self->join(std::move(session));
        }
      },
      .on_message = [weak](tcp::Session& session, std::unique_ptr<message::Message> msg)
      {
        if (const auto self{weak.lock()})
        {
          self->control(session, std::move(msg));
        }
      },
      .on_disconnected = [weak](const error_code reason)
      {
        if (const auto self{weak.lock()})
        {
          self->lost_server(reason);
        }
      }
    }, {.connect_timeout = _options.connect_timeout});
  }

  Membership::Endpoint Membership::endpoint() const noexcept
  {
    return _member ? _member->endpoint() : _bootstrap->endpoint();
  }

  void Membership::join(std::shared_ptr<tcp::Session> server)
  {
    _server = server;
    if (std::exchange(_direct, false))
    {
      _phase = Phase::kDirect;
      _handlers.on_connected(server);
      return;
    }
    if (!_captain && _options.relay_port)
    {
      try
      {
        _captain = std::make_shared<Captain>(_context, _bootstrap->endpoint().address().is_v6(), _options, _requests);
      }
      catch (const boost::system::system_error&)
      {
        // A busy listener port only disqualifies this candidate.
      }
    }
    const std::uint16_t port{_captain ? _captain->local_endpoint().port() : std::uint16_t{0}};
    _joining = Uuid::generate();
    deadline();
    if (server->async_send(message::JoinRequest{*_joining, port, port ? _options.relay_slots : 0u, _recovering}))
    {
      server->close();
    }
  }

  void Membership::control(tcp::Session& session, std::unique_ptr<message::Message> msg)
  {
    if (_phase == Phase::kDirect)
    {
      _handlers.on_message(session, std::move(msg));
      return;
    }
    if (!_joining)
    {
      if (const auto captain{_captain})
      {
        captain->receive(*msg);
        if (_recovering && captain->restored())
        {
          _recovering = false;
          _recovery.cancel();
        }
      }
      return;
    }
    if (msg->type() != MessageType::kJoinResponse || msg->uuid() != *_joining)
    {
      session.close();
      return;
    }
    _joining.reset();
    _deadline.cancel();
    const auto& role{static_cast<const message::JoinResponse&>(*msg)};
    if (role.role() == message::Role::kBusy)
    {
      _probed.insert(_bootstrap->endpoint());
      session.close();
      return;
    }
    if (role.role() == message::Role::kDirect && !_recovering)
    {
      // A receive-only client searches the shard before accepting direct
      // delivery. A repeated endpoint ends the search even if peers are down.
      if (_probed.insert(_bootstrap->endpoint()).second && _probed.size() < _endpoints.size())
      {
        session.close();
        return;
      }
    }
    _probed.clear();
    if (role.role() == message::Role::kCaptain && _captain)
    {
      const auto captain{_captain};
      const bool resumed{_recovering};
      captain->online(_server);
      if (resumed && captain->restored())
      {
        _recovering = false;
        _recovery.cancel();
      }
      if (!resumed && session.is_open())
      {
        connect_member(captain->local_endpoint(), captain->local_token());
      }
      return;
    }
    if (_recovering || role.role() == message::Role::kCaptain)
    {
      session.close();
      return;
    }
    _captain.reset();
    if (role.role() == message::Role::kDirect)
    {
      _phase = Phase::kDirect;
      _handlers.on_connected(_server);
      return;
    }
    error_code error;
    const auto address{asio::ip::make_address(role.address(), error)};
    if (error)
    {
      session.close();
      return;
    }
    connect_member({address, role.port()}, role.token());
  }

  void Membership::connect_member(const Endpoint& destination, const Uuid token)
  {
    _phase = Phase::kConnecting;
    _token = token;
    deadline();
    const auto weak{weak_from_this()};
    _member = tcp::Connector::start(_context, destination, {
      .on_connected = [token](const std::shared_ptr<tcp::Session>& session)
      {
        if (session->async_send(message::MemberHello{token}))
        {
          session->close();
        }
      },
      .on_message = [weak](tcp::Session& session, std::unique_ptr<message::Message> msg)
      {
        if (const auto self{weak.lock()})
        {
          self->receive(session, std::move(msg));
        }
      },
      .on_disconnected = [weak](const error_code reason)
      {
        if (const auto self{weak.lock()})
        {
          self->restart(reason, self->_phase == Phase::kConnecting);
        }
      }
    }, {.connect_timeout = _options.connect_timeout});
  }

  void Membership::receive(tcp::Session& session, std::unique_ptr<message::Message> msg)
  {
    if (_phase == Phase::kConnecting)
    {
      if (msg->type() != MessageType::kMemberWelcome || msg->uuid() != _token)
      {
        session.close();
        return;
      }
      _deadline.cancel();
      _phase = Phase::kMember;
      if (!_captain)
      {
        _bootstrap->stop();
        _bootstrap.reset();
        _server.reset();
      }
      _handlers.on_connected(session.shared_from_this());
    }
    else if (msg->type() == MessageType::kRetryResponse)
    {
      restart(asio::error::try_again, true);
    }
    else
    {
      _handlers.on_message(session, std::move(msg));
    }
  }

  void Membership::deadline()
  {
    _deadline.expires_after(std::min<std::chrono::steady_clock::duration>(_options.connect_timeout, 4s));
    _deadline.async_wait([weak{weak_from_this()}](const error_code error)
    {
      if (const auto self{weak.lock()}; self && !error)
      {
        if (self->_recovering && self->_server)
        {
          self->_server->close();
        }
        else
        {
          self->restart(asio::error::timed_out, true);
        }
      }
    });
  }

  void Membership::lost_server(const error_code reason)
  {
    _server.reset();
    _joining.reset();
    _deadline.cancel();
    if (_phase == Phase::kMember && _captain)
    {
      _captain->offline();
      if (!_recovering)
      {
        _recovering = true;
        _recovery.expires_after(5s);
        _recovery.async_wait([weak{weak_from_this()}](const error_code error)
        {
          if (const auto self{weak.lock()}; self && !error && self->_recovering)
          {
            self->restart(asio::error::timed_out, false);
          }
        });
      }
      return; // The bootstrap connector rotates endpoints without dropping members.
    }
    if (_phase == Phase::kConnecting)
    {
      restart(reason, false);
      return;
    }
    const bool connected{_phase == Phase::kDirect};
    _phase = Phase::kJoining;
    _captain.reset();
    if (connected)
    {
      _handlers.on_disconnected(reason);
    }
  }

  void Membership::restart(const error_code reason, const bool direct)
  {
    if (direct && _phase == Phase::kConnecting && !_captain && _server && _server->is_open())
    {
      _deadline.cancel();
      if (const auto member{std::move(_member)})
      {
        member->stop();
      }
      _phase = Phase::kDirect;
      _handlers.on_connected(_server);
      return;
    }
    const bool admitted{_phase == Phase::kMember};
    clear();
    _phase = Phase::kJoining;
    _direct = direct;
    _recovery.expires_after(std::chrono::milliseconds{100 + 4 * Uuid::generate().bytes()[0]});
    _recovery.async_wait([weak{weak_from_this()}](const error_code error)
    {
      if (const auto self{weak.lock()}; self && !error && self->_phase == Phase::kJoining)
      {
        self->start();
      }
    });
    if (admitted)
    {
      _handlers.on_disconnected(reason);
    }
  }

  void Membership::clear() noexcept
  {
    _deadline.cancel();
    _recovery.cancel();
    _recovering = false;
    _probed.clear();
    _joining.reset();
    if (const auto member{std::move(_member)})
    {
      member->stop();
    }
    if (const auto bootstrap{std::move(_bootstrap)})
    {
      bootstrap->stop();
    }
    _server.reset();
    _captain.reset();
  }

  void Membership::stop() noexcept
  {
    _phase = Phase::kStopped;
    clear();
  }
}
