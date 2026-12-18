#include "connector.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

#include "protocol/message.hpp"

namespace cipple::tcp
{
  std::shared_ptr<Connector> Connector::start(boost::asio::io_context& context,
                                              const boost::asio::ip::tcp::endpoint endpoint,
                                              ConnectorHandlers handlers, const ConnectorOptions options)
  {
    return start_any(context, {endpoint}, std::move(handlers), options);
  }

  std::shared_ptr<Connector> Connector::start_any(boost::asio::io_context& context,
                                                  std::vector<boost::asio::ip::tcp::endpoint> endpoints,
                                                  ConnectorHandlers handlers, const ConnectorOptions options)
  {
    if (endpoints.empty())
    {
      throw std::invalid_argument{"connector: at least one endpoint is required"};
    }
    options.session_limits.validate();
    if (options.connect_timeout <= std::chrono::steady_clock::duration::zero()
      || options.initial_retry_delay <= std::chrono::steady_clock::duration::zero()
      || options.max_retry_delay < options.initial_retry_delay)
    {
      throw std::invalid_argument{"connector: invalid connect timeout or retry delays"};
    }
    if (!handlers.on_connected || !handlers.on_message)
    {
      throw std::invalid_argument{"connector: connected and message handlers are required"};
    }
    auto connector{
      std::shared_ptr<Connector>{
        new Connector{context, std::move(endpoints), std::move(handlers), options}
      }
    };
    connector->connect();
    return connector;
  }

  Connector::Connector(boost::asio::io_context& context, std::vector<boost::asio::ip::tcp::endpoint> endpoints,
                       ConnectorHandlers handlers, const ConnectorOptions options)
    : _context{context}
      , _endpoints{std::move(endpoints)}
      , _handlers{std::move(handlers)}
      , _options{options}
      , _next_retry_delay{options.initial_retry_delay}
  {
  }

  Connector::~Connector() noexcept
  {
    stop();
  }

  const boost::asio::ip::tcp::endpoint& Connector::endpoint() const noexcept
  {
    return _endpoints[_endpoint_index];
  }

  void Connector::prefer_next(const boost::asio::ip::tcp::endpoint& target) noexcept
  {
    const auto found{std::ranges::find(_endpoints, target)};
    if (found != _endpoints.end() && target != endpoint())
    {
      std::swap(*found, _endpoints[(_endpoint_index + 1) % _endpoints.size()]);
    }
  }

  void Connector::stop()
  {
    if (_state == State::kStopped)
    {
      return;
    }
    _state = State::kStopped;
    _timer.reset();
    _connecting_socket.reset();
    if (auto session{std::move(_session)})
    {
      session->close();
    }
  }

  void Connector::connect()
  {
    _state = State::kConnecting;
    const auto attempt{++_attempt};
    const auto weak{weak_from_this()};
    _connecting_socket.emplace(_context);
    _connecting_socket->async_connect(endpoint(), [weak, attempt](const boost::system::error_code error)
    {
      if (const auto self{weak.lock()})
      {
        self->on_connect(attempt, error);
      }
    });
    _timer.emplace(_context, _options.connect_timeout);
    _timer->async_wait([weak, attempt](const boost::system::error_code error)
    {
      if (const auto self{weak.lock()}; !error && self)
      {
        self->on_connect_timeout(attempt);
      }
    });
  }

  void Connector::on_connect(const std::uint64_t attempt, const boost::system::error_code error)
  {
    if (_state != State::kConnecting || _attempt != attempt)
    {
      return;
    }
    _timer.reset();
    if (error)
    {
      _connecting_socket.reset();
      wait_to_retry();
      return;
    }

    auto socket{std::move(*_connecting_socket)};
    _connecting_socket.reset();
    const auto weak{weak_from_this()};
    _session = Session::start(std::move(socket),
                              [weak](Session& session, std::unique_ptr<message::Message> message)
                              {
                                if (const auto self{weak.lock()})
                                {
                                  self->_handlers.on_message(session, std::move(message));
                                  // A refusal can be a valid frame. Only reset backoff
                                  // if the handler actually kept the connection.
                                  if (session.is_open())
                                  {
                                    self->_attempts_in_round = 0;
                                    self->_next_retry_delay = self->_options.initial_retry_delay;
                                  }
                                }
                              },
                              [weak, attempt](const boost::system::error_code reason)
                              {
                                if (const auto self{weak.lock()})
                                {
                                  self->on_session_closed(attempt, reason);
                                }
                              }, _options.session_limits);
    _state = State::kConnected;
    _handlers.on_connected(_session);
  }

  void Connector::on_connect_timeout(const std::uint64_t attempt)
  {
    if (_state == State::kConnecting && _attempt == attempt)
    {
      _connecting_socket.reset();
      wait_to_retry();
    }
  }

  void Connector::on_session_closed(const std::uint64_t attempt, const boost::system::error_code reason)
  {
    if (_state != State::kConnected || _attempt != attempt)
    {
      return;
    }
    _session.reset();
    wait_to_retry();
    if (_handlers.on_disconnected)
    {
      _handlers.on_disconnected(reason);
    }
  }

  void Connector::wait_to_retry()
  {
    _state = State::kWaitingToRetry;
    _endpoint_index = (_endpoint_index + 1) % _endpoints.size();
    auto delay{_options.initial_retry_delay};
    if (++_attempts_in_round == _endpoints.size())
    {
      _attempts_in_round = 0;
      delay = _next_retry_delay;
      _next_retry_delay += std::min(_next_retry_delay, _options.max_retry_delay - _next_retry_delay);
    }
    _timer.emplace(_context, delay);
    _timer->async_wait([weak{weak_from_this()}, attempt{_attempt}](const boost::system::error_code error)
    {
      if (const auto self{weak.lock()};
        !error && self && self->_state == State::kWaitingToRetry && self->_attempt == attempt)
      {
        self->connect();
      }
    });
  }
}
