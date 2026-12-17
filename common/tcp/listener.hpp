#pragma once
#include <boost/asio/ip/tcp.hpp>

#include <functional>
#include <memory>

namespace cipple::tcp
{
  // A single I/O thread owns the listener and all accepted sockets.
  class Listener final
  {
  public:
    using Handler = std::function<void(boost::asio::ip::tcp::socket)>;

    Listener(boost::asio::io_context& context, const boost::asio::ip::tcp::endpoint& endpoint);
    Listener(const Listener&) = delete;
    Listener& operator=(const Listener&) = delete;

    const boost::asio::ip::tcp::endpoint& local_endpoint() const noexcept;
    bool is_open() const noexcept;
    void listen(Handler handler);
    void close() noexcept;

  private:
    struct Loop;
    std::shared_ptr<Loop> _loop;
    boost::asio::ip::tcp::endpoint _endpoint;
  };
}
