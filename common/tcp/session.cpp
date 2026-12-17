#include "session.hpp"

#include <boost/asio/buffer.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>

#include <new>
#include <stdexcept>
#include <utility>

#include "protocol/message.hpp"
#include "protocol/message_decoder.hpp"
#include "tcp/buffer_budget.hpp"

namespace cipple::tcp
{
  void SessionLimits::validate() const
  {
    validate_frame_limit(max_frame_length);
    if (max_queued_bytes == 0)
    {
      throw std::invalid_argument{"session: max queued bytes must be positive"};
    }
  }

  std::shared_ptr<Session> Session::start(boost::asio::ip::tcp::socket socket, MessageHandler on_message,
                                          CloseHandler on_close, const SessionLimits limits, DrainHandler on_drained)
  {
    limits.validate();
    if (!socket.is_open() || !on_message)
    {
      throw std::invalid_argument{"session: a connected socket and a message handler are required"};
    }
    auto session{
      std::shared_ptr<Session>{
        new Session{std::move(socket), std::move(on_message), std::move(on_close), limits, std::move(on_drained)}
      }
    };
    session->read_prefix();
    return session;
  }

  Session::Session(boost::asio::ip::tcp::socket socket, MessageHandler on_message, CloseHandler on_close,
                   const SessionLimits limits, DrainHandler on_drained)
    : _socket{std::move(socket)}
      , _limits{limits}
      , _on_message{std::move(on_message)}
      , _on_close{std::move(on_close)}
      , _on_drained{std::move(on_drained)}
  {
  }

  Session::~Session() noexcept
  {
    release_body();
  }

  Session::PendingWrite::PendingWrite(EncodedFrame frame, WriteHandler handler, BufferBudget* owner) noexcept
    : bytes{std::move(frame)}
      , on_written{std::move(handler)}
      , budget{owner}
  {
  }

  Session::PendingWrite::PendingWrite(PendingWrite&&) noexcept = default;

  Session::PendingWrite::~PendingWrite() noexcept
  {
    if (budget && bytes)
    {
      budget->release_frame(bytes);
    }
  }

  boost::system::error_code Session::async_send(const message::Message& message, WriteHandler on_written)
  {
    EncodedFrame frame;
    try
    {
      frame = encode_frame_shared(message, _limits.max_frame_length);
    }
    catch (const std::length_error&)
    {
      return boost::asio::error::message_size;
    }
    return async_send(std::move(frame), std::move(on_written));
  }

  boost::system::error_code Session::async_send(EncodedFrame frame, WriteHandler on_written)
  {
    if (_closed)
    {
      return boost::asio::error::not_connected;
    }
    if (!frame || frame->size() <= kFrameLengthPrefixSize)
    {
      return boost::asio::error::invalid_argument;
    }
    if (frame->size() - kFrameLengthPrefixSize > _limits.max_frame_length)
    {
      return boost::asio::error::message_size;
    }
    try
    {
      const auto decoded{try_decode_frame(*frame, _limits.max_frame_length)};
      if (!decoded || decoded->bytes_consumed != frame->size())
      {
        return boost::asio::error::invalid_argument;
      }
    }
    catch (const std::length_error&)
    {
      return boost::asio::error::message_size;
    }
    catch (const std::invalid_argument&)
    {
      return boost::asio::error::invalid_argument;
    }
    if (frame->size() > _limits.max_queued_bytes - _queued_bytes)
    {
      return boost::asio::error::no_buffer_space;
    }
    auto* budget{_limits.buffer_budget.get()};
    if (budget && !budget->reserve_frame(frame))
    {
      return boost::asio::error::no_buffer_space;
    }
    const auto size{frame->size()};
    _pending_writes.push_back({std::move(frame), std::move(on_written), budget});
    _queued_bytes += size;
    _last_enqueued = std::chrono::steady_clock::now();
    write_next();
    return {};
  }

  void Session::close()
  {
    const auto self{shared_from_this()};
    finish(boost::asio::error::operation_aborted);
  }

  bool Session::is_open() const noexcept
  {
    return !_closed;
  }

  std::size_t Session::queued_bytes() const noexcept
  {
    return _queued_bytes;
  }

  std::chrono::steady_clock::time_point Session::last_received() const noexcept
  {
    return _last_received;
  }

  std::chrono::steady_clock::time_point Session::last_enqueued() const noexcept
  {
    return _last_enqueued;
  }

  void Session::read_prefix()
  {
    boost::asio::async_read(_socket, boost::asio::buffer(_prefix),
                            [self{shared_from_this()}](const boost::system::error_code error, std::size_t)
                            {
                              self->on_prefix(error);
                            });
  }

  void Session::on_prefix(const boost::system::error_code error)
  {
    if (_closed)
    {
      return;
    }
    if (error)
    {
      finish(error);
      return;
    }

    std::size_t body_length;
    try
    {
      body_length = decode_frame_length(_prefix, _limits.max_frame_length);
    }
    catch (const std::length_error&)
    {
      finish(boost::asio::error::message_size);
      return;
    }
    catch (const std::invalid_argument&)
    {
      finish(make_error_code(boost::system::errc::protocol_error));
      return;
    }

    if (_limits.buffer_budget && !_limits.buffer_budget->reserve(body_length))
    {
      finish(boost::asio::error::no_buffer_space);
      return;
    }
    _body_length = body_length;
    try
    {
      _body = std::make_unique_for_overwrite<std::uint8_t[]>(body_length);
    }
    catch (const std::bad_alloc&)
    {
      release_body();
      finish(boost::asio::error::no_buffer_space);
      return;
    }
    boost::asio::async_read(_socket, boost::asio::buffer(_body.get(), _body_length),
                            [self{shared_from_this()}](const boost::system::error_code read_error, std::size_t)
                            {
                              self->on_body(read_error);
                            });
  }

  void Session::on_body(const boost::system::error_code error)
  {
    if (_closed || error)
    {
      release_body();
      finish(error);
      return;
    }

    std::unique_ptr<message::Message> message;
    try
    {
      message = decode_message({_body.get(), _body_length});
    }
    catch (const std::bad_alloc&)
    {
      release_body();
      finish(boost::asio::error::no_buffer_space);
      return;
    }
    catch (const std::logic_error&)
    {
      release_body();
      finish(make_error_code(boost::system::errc::protocol_error));
      return;
    }
    release_body();

    // A length prefix or an incomplete body cannot keep a connection alive.
    _last_received = std::chrono::steady_clock::now();
    // The message handler may close the session while it is executing.
    auto handler{std::move(_on_message)};
    handler(*this, std::move(message));
    if (!_closed)
    {
      _on_message = std::move(handler);
      read_prefix();
    }
  }

  void Session::release_body() noexcept
  {
    // Asio still borrows the memory between close() and the read completion.
    _body.reset();
    if (_limits.buffer_budget && _body_length)
    {
      _limits.buffer_budget->release(_body_length);
    }
    _body_length = 0;
  }

  void Session::write_next()
  {
    if (_closed || _active_write || _pending_writes.empty())
    {
      return;
    }
    _active_write.emplace(std::move(_pending_writes.front()));
    _pending_writes.pop_front();
    boost::asio::async_write(_socket, boost::asio::buffer(*_active_write->bytes),
                             [self{shared_from_this()}](const boost::system::error_code error, std::size_t)
                             {
                               self->on_write(error);
                             });
  }

  void Session::on_write(const boost::system::error_code error)
  {
    if (_closed)
    {
      _active_write.reset();
      return;
    }
    if (error)
    {
      finish(error);
      _active_write.reset();
      return;
    }

    auto on_written{std::move(_active_write->on_written)};
    _queued_bytes -= _active_write->bytes->size();
    _active_write.reset();
    if (on_written)
    {
      on_written({});
    }
    if (!_closed && !_queued_bytes && _on_drained)
    {
      _on_drained();
    }
    write_next();
  }

  void Session::finish(const boost::system::error_code reason)
  {
    if (_closed)
    {
      return;
    }
    _closed = true;
    boost::system::error_code ignored;
    _socket.close(ignored);
    _on_message = {};

    // The in-flight buffer stays valid until the cancelled write completes.
    if (_active_write && _active_write->on_written)
    {
      auto on_written{std::move(_active_write->on_written)};
      on_written(reason);
    }
    while (!_pending_writes.empty())
    {
      auto on_written{std::move(_pending_writes.front().on_written)};
      _pending_writes.pop_front();
      if (on_written)
      {
        on_written(reason);
      }
    }
    _queued_bytes = 0;
    if (auto on_close{std::move(_on_close)})
    {
      on_close(reason);
    }
  }
}
