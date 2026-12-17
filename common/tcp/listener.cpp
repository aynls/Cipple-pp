#include "listener.hpp"

#include <boost/asio/steady_timer.hpp>

#include <chrono>
#include <iostream>
#include <stdexcept>
#include <utility>

namespace cipple::tcp
{
  namespace asio = boost::asio;

  struct Listener::Loop : std::enable_shared_from_this<Loop>
  {
    Loop(asio::io_context& context, const asio::ip::tcp::endpoint& endpoint)
      : acceptor{context, endpoint, false}, retry{context}
    {
    }

    void next()
    {
      acceptor.async_accept([weak{weak_from_this()}](const boost::system::error_code error,
                                                    asio::ip::tcp::socket socket)
      {
        if (const auto self{weak.lock()})
        {
          if (error)
          {
            self->back_off(error);
            return;
          }
          self->failed = false;
          self->next();
          self->handler(std::move(socket));
        }
      });
    }

    void back_off(const boost::system::error_code error)
    {
      // A transient accept failure must neither stop established connections
      // nor spin when the process is temporarily out of socket resources.
      if (!std::exchange(failed, true))
      {
        std::cerr << "TCP accept failed, retrying: " << error.message() << '\n';
      }
      retry.expires_after(std::chrono::milliseconds{250});
      retry.async_wait([weak{weak_from_this()}](const boost::system::error_code result)
      {
        if (const auto self{weak.lock()}; self && !result)
        {
          self->next();
        }
      });
    }

    asio::ip::tcp::acceptor acceptor;
    asio::steady_timer retry;
    Handler handler;
    bool failed{false};
  };

  Listener::Listener(asio::io_context& context, const asio::ip::tcp::endpoint& endpoint)
    : _loop{std::make_shared<Loop>(context, endpoint)}, _endpoint{_loop->acceptor.local_endpoint()}
  {
  }

  const asio::ip::tcp::endpoint& Listener::local_endpoint() const noexcept
  {
    return _endpoint;
  }

  bool Listener::is_open() const noexcept
  {
    return _loop != nullptr;
  }

  void Listener::listen(Handler handler)
  {
    if (!_loop || _loop->handler || !handler)
    {
      throw std::logic_error{"TCP listener needs one handler on an open socket"};
    }
    _loop->handler = std::move(handler);
    _loop->next();
  }

  void Listener::close() noexcept
  {
    _loop.reset();
  }
}
