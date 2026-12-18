#include "request_channel.hpp"

#include <algorithm>

#include "client.hpp"
#include "protocol/message.hpp"

namespace cipple::client
{
  namespace asio = boost::asio;

  RequestChannel::RequestChannel(asio::io_context& context, std::vector<asio::ip::tcp::endpoint> endpoints,
                                 const ClientOptions& options)
    : _context{context}
      , _endpoints{std::move(endpoints)}
      , _timeout{options.connect_timeout}
      , _pending{std::make_shared<PendingRequests>(context, options)}
      , _idle{context}
  {
  }

  void RequestChannel::send(const message::Message& request, const message::MessageType response,
                            PendingRequests::Handler handler)
  {
    if (_stopped)
    {
      handler(asio::error::operation_aborted, nullptr);
      return;
    }
    if (!_connector)
    {
      connect();
    }
    _pending->send(_session, request, response, std::move(handler), true);
  }

  void RequestChannel::connect()
  {
    const auto weak{weak_from_this()};
    auto endpoints{_endpoints};
    if (const auto leader{_pending->leader()})
    {
      std::rotate(endpoints.begin(), std::ranges::find(endpoints, *leader), endpoints.end());
    }
    _connector = tcp::Connector::start_any(_context, std::move(endpoints), {
      .on_connected = [weak](std::shared_ptr<tcp::Session> session)
      {
        if (const auto self{weak.lock()})
        {
          self->_session = session;
          self->_pending->replay(*session);
        }
      },
      .on_message = [weak](tcp::Session& session, std::unique_ptr<message::Message> reply)
      {
        if (const auto self{weak.lock()})
        {
          self->_pending->receive(session, *reply, self->_connector.get());
        }
      },
      .on_disconnected = [weak](boost::system::error_code)
      {
        if (const auto self{weak.lock()})
        {
          self->_session.reset();
        }
      }
    }, {.connect_timeout = _timeout});
    check_idle();
  }

  void RequestChannel::check_idle()
  {
    _idle.expires_after(std::chrono::seconds{2});
    _idle.async_wait([weak{weak_from_this()}](const boost::system::error_code error)
    {
      if (const auto self{weak.lock()}; self && !error && !self->_stopped)
      {
        if (self->_pending->empty())
        {
          self->_session.reset();
          self->_connector->stop();
          self->_connector.reset();
        }
        else
        {
          self->check_idle();
        }
      }
    });
  }

  void RequestChannel::stop()
  {
    _stopped = true;
    _idle.cancel();
    if (_connector)
    {
      _connector->stop();
    }
    _session.reset();
    _pending->stop();
  }
}
