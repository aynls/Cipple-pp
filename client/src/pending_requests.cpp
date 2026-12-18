#include "pending_requests.hpp"

#include <boost/asio/error.hpp>
#include <boost/asio/io_context.hpp>

#include <algorithm>
#include <stdexcept>
#include <utility>
#include <vector>

#include "client.hpp"
#include "protocol/message.hpp"
#include "protocol/message_type.hpp"
#include "tcp/session.hpp"
#include "tcp/connector.hpp"
#include "protocol/cluster/not_leader_response.hpp"

namespace cipple::client
{
  namespace
  {
    namespace asio = boost::asio;
    using boost::system::error_code;
    using message::MessageType;

    bool retryable(const MessageType type) noexcept
    {
      return type == MessageType::kGetResponse || type == MessageType::kPutResponse
        || type == MessageType::kDeleteResponse;
    }
  }

  PendingRequests::PendingRequests(asio::io_context& context, const ClientOptions& options)
    : _context{context}
      , _timeout{options.request_timeout}
      , _max_requests{options.max_pending_requests}
      , _max_bytes{options.max_pending_bytes}
      , _members{options.members}
  {
  }

  bool PendingRequests::empty() const noexcept
  {
    return _requests.empty();
  }

  void PendingRequests::send(const std::shared_ptr<tcp::Session>& session, const message::Message& request,
                             const MessageType response_type, Handler handler, const bool allow_queue)
  {
    if (!allow_queue && (!session || !session->is_open()))
    {
      handler(asio::error::not_connected, nullptr);
      return;
    }
    const auto id{request.uuid()};
    if (_requests.contains(id))
    {
      handler(asio::error::already_started, nullptr);
      return;
    }
    if (_requests.size() >= _max_requests)
    {
      handler(ClientError::kClientBusy, nullptr);
      return;
    }
    const auto body_size{request.encoded_size()};
    if (body_size > tcp::kDefaultMaxFrameLength || body_size + tcp::kFrameLengthPrefixSize > _max_bytes)
    {
      handler(asio::error::message_size, nullptr);
      return;
    }
    if (body_size + tcp::kFrameLengthPrefixSize > _max_bytes - _bytes)
    {
      handler(ClientError::kClientBusy, nullptr);
      return;
    }

    auto frame{tcp::encode_frame_shared(request)};
    const auto generation{++_generation};
    const auto entry{_requests.emplace(id, Request{response_type, std::move(handler), generation,
                                                   asio::steady_timer{_context, _timeout}, std::move(frame)}).first};
    _bytes += entry->second.frame->size();
    if (session && session->is_open())
    {
      if (const auto error{session->async_send(entry->second.frame)})
      {
        take(entry)(error, nullptr);
        return;
      }
    }
    entry->second.deadline.async_wait([weak{weak_from_this()}, id, generation](const error_code error)
    {
      if (const auto self{weak.lock()}; self && !error)
      {
        self->expire(id, generation);
      }
    });
  }

  PendingRequests::Handler PendingRequests::take(const Table::iterator entry) noexcept
  {
    // Return the quota before invoking application code, which may issue another request.
    _bytes -= entry->second.frame->size();
    auto handler{std::move(entry->second.handler)};
    _requests.erase(entry);
    return handler;
  }

  void PendingRequests::expire(const Uuid& id, const std::uint64_t generation)
  {
    const auto entry{_requests.find(id)};
    if (entry != _requests.end() && entry->second.generation == generation)
    {
      take(entry)(asio::error::timed_out, nullptr);
    }
  }

  std::optional<asio::ip::tcp::endpoint> PendingRequests::leader() const noexcept
  {
    return _leader;
  }

  bool PendingRequests::contains(const Uuid& id) const noexcept
  {
    return _requests.contains(id);
  }

  void PendingRequests::receive(tcp::Session& session, const message::Message& response, tcp::Connector* connector)
  {
    const auto entry{_requests.find(response.uuid())};
    if (entry == _requests.end())
    {
      return;
    }
    const auto expected{entry->second.type};
    if (response.type() == MessageType::kWrongShardResponse)
    {
      take(entry)(ClientError::kWrongShard, nullptr);
    }
    else if ((response.type() == MessageType::kRetryResponse
              && (retryable(expected) || expected == MessageType::kSubscribeResponse))
             || (response.type() == MessageType::kNotLeaderResponse && retryable(expected)))
    {
      if (connector && response.type() == MessageType::kNotLeaderResponse)
      {
        _leader.reset();
        const auto& hint{static_cast<const message::NotLeaderResponse&>(response)};
        const auto target{_members.find(hint.leader_id())};
        // Follow at most one hint per term. Conflicting hints cannot trap retries.
        if (target != _members.end() && hint.term() > _hint_term)
        {
          _hint_term = hint.term();
          connector->prefer_next(target->second);
        }
      }
      session.close();
    }
    else if (response.type() != expected)
    {
      take(entry)(make_error_code(boost::system::errc::protocol_error), nullptr);
    }
    else
    {
      if (connector && retryable(expected))
      {
        _leader = connector->endpoint();
      }
      take(entry)({}, &response);
    }
  }

  void PendingRequests::replay(tcp::Session& session)
  {
    // Only cluster requests survive disconnect. The first callback can stop
    // the client, so detach all failures before reporting any of them.
    std::vector<Table::iterator> ordered;
    ordered.reserve(_requests.size());
    for (auto it{_requests.begin()}; it != _requests.end(); ++it)
    {
      ordered.push_back(it);
    }
    std::ranges::sort(ordered, {}, [](const auto& entry) { return entry->second.generation; });

    std::vector<std::pair<Handler, error_code>> failed;
    for (const auto entry : ordered)
    {
      if (const auto error{session.async_send(entry->second.frame)})
      {
        failed.emplace_back(take(entry), error);
      }
    }
    for (const auto& [handler, error] : failed)
    {
      handler(error, nullptr);
    }
  }

  void PendingRequests::cancel(const error_code reason, const bool keep_retryable)
  {
    std::vector<Handler> failed;
    for (auto it{_requests.begin()}; it != _requests.end();)
    {
      const auto entry{it++};
      if (!keep_retryable || !retryable(entry->second.type))
      {
        failed.push_back(take(entry));
      }
    }
    for (const auto& handler : failed)
    {
      handler(reason, nullptr);
    }
  }

  void PendingRequests::disconnect(const error_code reason)
  {
    cancel(reason, true);
  }

  void PendingRequests::stop()
  {
    cancel(asio::error::operation_aborted, false);
  }
}
