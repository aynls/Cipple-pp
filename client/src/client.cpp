#include "client.hpp"

#include "pending_requests.hpp"

#include <boost/asio/error.hpp>

#include <algorithm>
#include <stdexcept>
#include <utility>
#include <vector>

#include "protocol/configuration/delete_request.hpp"
#include "protocol/configuration/delete_response.hpp"
#include "protocol/subscription/dispatch_request.hpp"
#include "protocol/subscription/dispatch_response.hpp"
#include "protocol/subscription/relay_messages.hpp"
#include "subscription/relay_peers.hpp"
#include "protocol/configuration/get_request.hpp"
#include "protocol/configuration/get_response.hpp"
#include "protocol/heartbeat/heartbeat_request.hpp"
#include "protocol/heartbeat/heartbeat_response.hpp"
#include "protocol/configuration/put_request.hpp"
#include "protocol/configuration/put_response.hpp"
#include "protocol/frame_codec.hpp"
#include "protocol/subscription/subscribe_request.hpp"
#include "protocol/subscription/subscribe_response.hpp"
#include "protocol/subscription/unsubscribe_request.hpp"
#include "protocol/subscription/unsubscribe_response.hpp"
#include "tcp/connector.hpp"

namespace cipple::client
{
  namespace
  {
    namespace asio = boost::asio;
    using boost::system::error_code;
    using message::MessageType;

    class ClientErrorCategory final : public boost::system::error_category
    {
    public:
      const char* name() const noexcept override
      {
        return "cipple-client";
      }

      std::string message(const int value) const override
      {
        switch (static_cast<ClientError>(value))
        {
        case ClientError::kWrongShard:
          return "request routed to the wrong shard";
        case ClientError::kClientBusy:
          return "client pending request limit reached";
        case ClientError::kSubscriptionLimit:
          return "connection subscription limit reached";
        case ClientError::kServerBusy:
          return "server subscription capacity exhausted";
        case ClientError::kSubscriptionKeyTooLong:
          return "subscription application and key exceed the byte limit";
        }
        return "unknown client error";
      }
    };

    error_code subscription_error(const message::SubscribeStatus status) noexcept
    {
      switch (status)
      {
      case message::SubscribeStatus::kAccepted:
        return {};
      case message::SubscribeStatus::kConnectionLimit:
        return ClientError::kSubscriptionLimit;
      case message::SubscribeStatus::kServerBusy:
        return ClientError::kServerBusy;
      case message::SubscribeStatus::kKeyTooLong:
        return ClientError::kSubscriptionKeyTooLong;
      }
      return make_error_code(boost::system::errc::protocol_error);
    }

    template <typename Response>
    auto write_handler(Client::WriteHandler on_done)
    {
      return [on_done = std::move(on_done)](const error_code error, const message::Message* response)
      {
        if (on_done)
        {
          on_done(error, error ? entity::WriteResult{} : static_cast<const Response&>(*response).result());
        }
      };
    }
  }

  boost::system::error_code make_error_code(const ClientError error) noexcept
  {
    static const ClientErrorCategory category;
    return {static_cast<int>(error), category};
  }

  void ClientOptions::validate() const
  {
    if (request_timeout <= std::chrono::steady_clock::duration::zero())
    {
      throw std::invalid_argument{"client: request timeout must be positive"};
    }
    if (heartbeat_interval && (*heartbeat_interval <= std::chrono::steady_clock::duration::zero()
        || *heartbeat_interval > std::chrono::steady_clock::duration::max() / 4))
    {
      throw std::invalid_argument{"client: invalid heartbeat interval"};
    }
    if (relay_port && (!relay_slots || relay_slots > message::kMaxRelaySlots))
    {
      throw std::invalid_argument{"client: relay slots must be between 1 and 64"};
    }
    if (!max_pending_requests || !max_pending_bytes)
    {
      throw std::invalid_argument{"client: pending request limits must be positive"};
    }
    if (!max_subscriptions || !max_subscription_key_bytes || max_subscription_key_bytes > tcp::kDefaultMaxFrameLength)
    {
      throw std::invalid_argument{"client: invalid subscription limits"};
    }
  }

  std::shared_ptr<Client> Client::start(asio::io_context& context, const asio::ip::tcp::endpoint& endpoint,
                                        ClientHandlers handlers)
  {
    return start_any(context, {endpoint}, std::move(handlers));
  }

  std::shared_ptr<Client> Client::start_any(asio::io_context& context,
                                            std::vector<asio::ip::tcp::endpoint> endpoints,
                                            ClientHandlers handlers, const ClientOptions options)
  {
    options.validate();
    auto client{std::shared_ptr<Client>{new Client{context, std::move(handlers), options}}};
    const auto weak{client->weak_from_this()};
    client->_connector = tcp::Connector::start_any(context, std::move(endpoints), {
                                                     .on_connected = [weak](std::shared_ptr<tcp::Session> session)
                                                     {
                                                       if (const auto self{weak.lock()})
                                                       {
                                                         self->_session = session;
                                                         self->start_relay(session);
                                                         if (self->_session != session)
                                                         {
                                                           return;
                                                         }
                                                         self->_requests->replay(*session);
                                                         self->restore_watches();
                                                         if (self->_session != session)
                                                         {
                                                           return;
                                                         }
                                                         self->schedule_heartbeat();
                                                         if (self->_handlers.on_connected)
                                                         {
                                                           self->_handlers.on_connected();
                                                         }
                                                       }
                                                     },
                                                     .on_message = [weak](
                                                       tcp::Session& session, std::unique_ptr<message::Message> message)
                                                     {
                                                       if (const auto self{weak.lock()})
                                                       {
                                                         self->on_message(session, *message);
                                                       }
                                                     },
                                                     .on_disconnected = [weak](const error_code reason)
                                                     {
                                                       if (const auto self{weak.lock()})
                                                       {
                                                         self->_heartbeat_timer.reset();
                                                         self->_watch_retry.reset();
                                                         self->_retry_delay = {};
                                                         self->_heartbeat_id.reset();
                                                         if (auto relay{std::exchange(self->_relay, {})})
                                                         {
                                                           relay->stop();
                                                         }
                                                         self->_session.reset();
                                                         for (const auto& [topic, watch] : self->_watches)
                                                         {
                                                           watch->active = false;
                                                           watch->retry_order = 0;
                                                         }
                                                         self->_requests->disconnect(reason);
                                                         if (self->_connector && self->_handlers.on_disconnected)
                                                         {
                                                           self->_handlers.on_disconnected(reason);
                                                         }
                                                       }
                                                     },
                                                   }, {.connect_timeout = options.connect_timeout});
    return client;
  }

  Client::Client(asio::io_context& context, ClientHandlers handlers, const ClientOptions options)
    : _context{context}
      , _handlers{std::move(handlers)}
      , _options{options}
      , _heartbeat_interval{options.heartbeat_interval.value_or(std::chrono::seconds{5})}
      , _requests{std::make_shared<PendingRequests>(context, options)}
  {
  }

  Client::~Client() noexcept = default;

  bool Client::is_connected() const noexcept
  {
    return _session && _session->is_open();
  }

  std::optional<asio::ip::tcp::endpoint> Client::remote_endpoint() const noexcept
  {
    if (is_connected())
    {
      return _connector->endpoint();
    }
    return std::nullopt;
  }

  void Client::stop()
  {
    const auto self{shared_from_this()};
    if (auto connector{std::move(_connector)})
    {
      _heartbeat_timer.reset();
      _watch_retry.reset();
      if (auto relay{std::exchange(_relay, {})})
      {
        relay->stop();
      }
      _session.reset();
      _watches.clear();
      connector->stop();
      _requests->stop();
    }
  }

  void Client::put(std::string application_name, std::string key, std::string value, WriteHandler on_done,
                   const WriteOptions options)
  {
    const auto uuid{options.request_id ? *options.request_id : Uuid::generate_v7()};
    _requests->send(_session, message::PutRequest{uuid, std::move(application_name), std::move(key), std::move(value), options.condition},
         MessageType::kPutResponse, write_handler<message::PutResponse>(std::move(on_done)));
  }

  void Client::erase(std::string application_name, std::string key, WriteHandler on_done, const WriteOptions options)
  {
    const auto uuid{options.request_id ? *options.request_id : Uuid::generate_v7()};
    _requests->send(_session, message::DeleteRequest{uuid, std::move(application_name), std::move(key), options.condition},
         MessageType::kDeleteResponse, write_handler<message::DeleteResponse>(std::move(on_done)));
  }

  void Client::get(std::string application_name, std::string key, GetHandler on_done)
  {
    if (!tcp::state_fits_frame(application_name.size(), key.size()))
    {
      if (on_done)
      {
        on_done(asio::error::message_size, nullptr);
      }
      return;
    }
    _requests->send(_session, message::GetRequest{Uuid::generate(), std::move(application_name), std::move(key)}, MessageType::kGetResponse,
         [on_done{std::move(on_done)}](const error_code error, const message::Message* response)
         {
           if (on_done)
           {
             on_done(error, error ? nullptr : &static_cast<const message::GetResponse&>(*response).state());
           }
         });
  }

  void Client::subscribe(std::string application_name, std::string key, Subscription::Handler apply,
                         StatusHandler on_registered)
  {
    const entity::ConfigKey topic{std::move(application_name), std::move(key)};
    error_code error;
    if (!_connector)
    {
      error = asio::error::operation_aborted;
    }
    else if (!entity::key_fits(topic, _options.max_subscription_key_bytes))
    {
      error = ClientError::kSubscriptionKeyTooLong;
    }
    else if (!tcp::state_fits_frame(topic.first.size(), topic.second.size()))
    {
      error = asio::error::message_size;
    }
    else if (_watches.size() >= _options.max_subscriptions && !_watches.contains(topic))
    {
      error = ClientError::kSubscriptionLimit;
    }
    if (error)
    {
      if (on_registered)
      {
        on_registered(error, false);
      }
      return;
    }
    auto watch{std::make_shared<Watch>(Watch{Subscription{std::move(apply)}, std::move(on_registered)})};
    if (_relay && _watches.contains(topic))
    {
      _relay->track(topic, false);
    }
    _watches.insert_or_assign(topic, watch);
    if (is_connected())
    {
      register_watch(topic, watch);
    }
  }

  void Client::register_watch(const entity::ConfigKey& topic, const std::shared_ptr<Watch>& watch, const bool retry)
  {
    const message::SubscribeRequest request{Uuid::generate(), topic.first, topic.second, watch->subscription.accepted()};
    _requests->send(_session, request, MessageType::kSubscribeResponse,
         [weak{weak_from_this()}, topic, watch, retry](const error_code error, const message::Message* response)
         {
           const auto self{weak.lock()};
           if (!self || !self->is_connected())
           {
             return;
           }
           if (retry)
           {
             self->_watch_retry.reset();
           }
           const auto entry{self->_watches.find(topic)};
           if (entry == self->_watches.end() || entry->second != watch)
           {
             if (retry)
             {
               self->schedule_watch_retry(false);
             }
             return;
           }
           if (error && error != ClientError::kWrongShard && error != asio::error::message_size
               && error != ClientError::kClientBusy)
           {
             // A lost SUBSCRIBE response leaves the server-side registration uncertain.
             self->_session->close();
             return;
           }
           const auto result{error ? error : subscription_error(
             static_cast<const message::SubscribeResponse&>(*response).status())};
           watch->active = !result;
           if (result == ClientError::kServerBusy || result == ClientError::kClientBusy)
           {
             watch->retry_order = ++self->_retry_order;
             self->schedule_watch_retry(true);
           }
           else if (!watch->active)
           {
             self->_watches.erase(entry);
           }
           else
           {
             if (self->_relay)
             {
               self->_relay->track(topic, true);
             }
           }
           if (retry && !watch->retry_order)
           {
             self->schedule_watch_retry(false);
           }
           if (watch->on_registered)
           {
             watch->on_registered(result, watch->active);
           }
         });
  }

  void Client::schedule_watch_retry(const bool backoff)
  {
    if (_watch_retry)
    {
      return;
    }
    using namespace std::chrono_literals;
    _retry_delay = backoff ? std::clamp(_retry_delay * 2, 250ms, 5000ms) : 0ms;
    _watch_retry.emplace(_context, _retry_delay);
    _watch_retry->async_wait([weak{weak_from_this()}, session{std::weak_ptr<tcp::Session>{_session}}](
      const error_code error)
    {
      const auto self{weak.lock()};
      if (self && !error && self->_session && self->_session == session.lock())
      {
        self->retry_next_watch();
      }
    });
  }

  void Client::retry_next_watch()
  {
    // The bounded watch table doubles as a FIFO. Cancellation and replacement
    // cannot leave a stale key in a second queue.
    auto next{_watches.end()};
    for (auto entry{_watches.begin()}; entry != _watches.end(); ++entry)
    {
      const auto order{entry->second->retry_order};
      if (order && (next == _watches.end() || order < next->second->retry_order))
      {
        next = entry;
      }
    }
    if (next == _watches.end())
    {
      _watch_retry.reset();
      _retry_delay = {};
      return;
    }
    next->second->retry_order = 0;
    // Keep the timer slot occupied until this one probe returns.
    register_watch(next->first, next->second, true);
  }

  void Client::restore_watches()
  {
    // A synchronous send failure can close the session and reenter user code.
    const auto watches{_watches};
    for (const auto& [topic, watch] : watches)
    {
      if (!is_connected())
      {
        break;
      }
      register_watch(topic, watch);
    }
  }

  void Client::unsubscribe(std::string application_name, std::string key, StatusHandler on_done)
  {
    const entity::ConfigKey topic{application_name, key};
    const bool tracked{_watches.erase(topic) != 0};
    if (_relay)
    {
      _relay->track(topic, false);
    }
    if (!is_connected())
    {
      if (on_done)
      {
        on_done({}, true);
      }
      return;
    }
    _requests->send(_session, message::UnsubscribeRequest{Uuid::generate(), std::move(application_name), std::move(key)},
         MessageType::kUnsubscribeResponse,
         [session{std::weak_ptr<tcp::Session>{_session}}, tracked, on_done{std::move(on_done)}](
           const error_code error, const message::Message* response)
         {
           const bool success{!error && static_cast<const message::UnsubscribeResponse&>(*response).success()};
           // Without confirmation, heartbeats could keep an orphaned server watch alive.
           if (tracked && !success)
           {
             if (const auto owner{session.lock()}; owner && owner->is_open())
             {
               owner->close();
             }
           }
           if (on_done)
           {
             on_done(error, success);
           }
         });
  }

  void Client::schedule_heartbeat()
  {
    // A single timer covers all watches. Normal traffic only moves timestamps.
    const auto due{std::min(_session->last_enqueued() + _heartbeat_interval,
                            _session->last_received() + 3 * _heartbeat_interval)};
    _heartbeat_timer.emplace(_context, due);
    _heartbeat_timer->async_wait(
      [weak{weak_from_this()}, session{std::weak_ptr<tcp::Session>{_session}}](const error_code error)
      {
        const auto self{weak.lock()};
        const auto connection{session.lock()};
        if (!error && self && connection && connection == self->_session)
        {
          self->check_heartbeat(*connection);
        }
      });
  }

  void Client::check_heartbeat(tcp::Session& session)
  {
    const auto now{std::chrono::steady_clock::now()};
    if (now - session.last_received() >= 3 * _heartbeat_interval)
    {
      session.close();
      return;
    }
    if (now - session.last_enqueued() >= _heartbeat_interval)
    {
      _heartbeat_id = Uuid::generate();
      if (session.async_send(message::HeartbeatRequest{*_heartbeat_id}))
      {
        session.close();
        return;
      }
    }
    schedule_heartbeat();
  }

  void Client::start_relay(const std::shared_ptr<tcp::Session>& session)
  {
    if (!_options.relay_member && !_options.relay_port)
    {
      return;
    }
    const auto weak{weak_from_this()};
    auto relay{std::make_shared<RelayPeers>(_context, session,
      [weak, control{std::weak_ptr<tcp::Session>{session}}](const message::DispatchRequest& dispatch)
      {
        const auto self{weak.lock()};
        const auto current{control.lock()};
        if (self && current && self->_session == current)
        {
          self->deliver(*current, dispatch);
        }
      })};
    _relay = relay;
    relay->start(_connector->endpoint().address().is_v6(), _options.relay_port, _options.relay_slots);
  }

  void Client::deliver(tcp::Session& session, const message::DispatchRequest& dispatch)
  {
    const auto& state{dispatch.state()};
    const auto found{_watches.find({state.application_name(), state.key()})};
    if (found == _watches.end() || !found->second->active)
    {
      return;
    }
    // The application may unsubscribe or replace itself inside the callback.
    const auto watch{found->second};
    const bool handled{watch->subscription.accept(state)};
    if (!handled && _handlers.on_rejected)
    {
      _handlers.on_rejected(state);
    }
    if (_session.get() == &session && session.is_open()
      && session.async_send(message::DispatchResponse{dispatch.uuid(), handled}))
    {
      session.close();
    }
  }

  void Client::on_message(tcp::Session& session, const message::Message& message)
  {
    if (_session.get() != &session)
    {
      return;
    }
    if (message.type() == MessageType::kHeartbeatResponse)
    {
      if (_heartbeat_id == message.uuid())
      {
        _heartbeat_id.reset();
        if (!static_cast<const message::HeartbeatResponse&>(message).success())
        {
          session.close();
        }
      }
      return;
    }
    if (message.type() == MessageType::kDispatchRequest)
    {
      deliver(session, static_cast<const message::DispatchRequest&>(message));
      return;
    }
    if (auto relay{_relay})
    {
      switch (message.type())
      {
      case MessageType::kRelayRoute:
        relay->route(static_cast<const message::RelayRoute&>(message));
        return;
      case MessageType::kRelayStatus:
        if (!static_cast<const message::RelayStatus&>(message).ready())
        {
          relay->revoke(message.uuid());
        }
        return;
      case MessageType::kRelayDispatch:
        relay->forward(static_cast<const message::RelayDispatch&>(message));
        return;
      default:
        break;
      }
    }

    _requests->receive(session, message);
  }
}
