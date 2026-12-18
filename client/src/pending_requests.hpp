#pragma once
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/steady_timer.hpp>
#include <map>
#include <optional>
#include <boost/system/error_code.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <unordered_map>

#include "protocol/frame_codec.hpp"
#include "uuid.hpp"

namespace cipple::message
{
  enum class MessageType : std::uint8_t;
}

namespace cipple::tcp
{
  class Session;
  class Connector;
}

namespace cipple::client
{
  struct ClientOptions;

  // Owns the original encoded request until the operation finishes. Reconnecting
  // never allocates a second slot or extends the original deadline.
  class PendingRequests final : public std::enable_shared_from_this<PendingRequests>
  {
  public:
    using Handler = std::function<void(boost::system::error_code, const message::Message*)>;

    PendingRequests(boost::asio::io_context& context, const ClientOptions& options);

    void send(const std::shared_ptr<tcp::Session>& session, const message::Message& request,
              message::MessageType response_type, Handler handler, bool allow_queue = false);
    bool empty() const noexcept;
    void receive(tcp::Session& session, const message::Message& response, tcp::Connector* connector);
    std::optional<boost::asio::ip::tcp::endpoint> leader() const noexcept;
    bool contains(const Uuid& id) const noexcept;
    void replay(tcp::Session& session);
    void disconnect(boost::system::error_code reason);
    void stop();

  private:
    struct Request
    {
      message::MessageType type;
      Handler handler;
      std::uint64_t generation;
      boost::asio::steady_timer deadline;
      tcp::EncodedFrame frame;
    };

    using Table = std::unordered_map<Uuid, Request>;

    Handler take(Table::iterator entry) noexcept;
    void expire(const Uuid& id, std::uint64_t generation);
    void cancel(boost::system::error_code reason, bool keep_retryable);

    boost::asio::io_context& _context;
    const std::chrono::steady_clock::duration _timeout;
    const std::size_t _max_requests;
    const std::size_t _max_bytes;
    std::size_t _bytes{0};
    std::uint64_t _generation{0};
    Table _requests;
    const std::map<std::uint32_t, boost::asio::ip::tcp::endpoint> _members;
    std::uint64_t _hint_term{0};
    std::optional<boost::asio::ip::tcp::endpoint> _leader;
  };
}
