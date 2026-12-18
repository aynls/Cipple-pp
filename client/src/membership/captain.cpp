#include "captain.hpp"

#include <boost/asio/post.hpp>

#include <algorithm>
#include <stdexcept>
#include <utility>

#include "client.hpp"
#include "connection/request_channel.hpp"
#include "protocol/cluster/retry_response.hpp"
#include "protocol/cluster/wrong_shard_response.hpp"
#include "protocol/configuration/get_request.hpp"
#include "protocol/configuration/get_response.hpp"
#include "protocol/heartbeat/heartbeat_request.hpp"
#include "protocol/heartbeat/heartbeat_response.hpp"
#include "protocol/membership/messages.hpp"
#include "protocol/subscription/dispatch_request.hpp"
#include "protocol/subscription/dispatch_response.hpp"
#include "protocol/subscription/subscribe_request.hpp"
#include "protocol/subscription/subscribe_response.hpp"
#include "protocol/subscription/unsubscribe_request.hpp"
#include "protocol/subscription/unsubscribe_response.hpp"
#include "tcp/buffer_budget.hpp"

namespace cipple::client
{
  namespace asio = boost::asio;
  using message::MessageType;
  using message::SubscribeStatus;
  using namespace std::chrono_literals;

  namespace
  {
    void send(tcp::Session& session, const message::Message& message)
    {
      if (session.async_send(message))
      {
        session.close();
      }
    }
  }

  Captain::Captain(asio::io_context& context, const bool ipv6, const ClientOptions& options,
                   std::shared_ptr<RequestChannel> requests)
    : _slots{options.relay_slots}
      , _max_keys{options.max_subscriptions}
      , _heartbeat{options.heartbeat_interval}
      , _local_token{Uuid::generate()}
      , _listener{context, {ipv6 ? asio::ip::tcp::v6() : asio::ip::tcp::v4(), options.relay_port.value()}}
      , _timer{context}
      , _budget{std::make_shared<tcp::BufferBudget>(options.max_relay_buffer_bytes)}
      , _requests{std::move(requests)}
      , _cache{options.max_cache_bytes}
      , _hub{[this](const Key& key) -> std::optional<entity::ConfigurationState>
        {
          const auto it{_entries.find(key)};
          const auto* state{_cache.find(key)};
          if (!_upstream || it == _entries.end() || !it->second.active || !state)
          {
            return {};
          }
          return *state;
        }, {_slots + 1, _max_keys, (_slots + 1) * _max_keys, options.max_subscription_key_bytes,
            options.max_relay_buffer_bytes, 15s}}
  {
  }

  Captain::~Captain() noexcept
  {
    _listener.close();
    _hub.stop();
    for (const auto& [id, peer] : _peers)
    {
      peer.session->close();
    }
  }

  asio::ip::tcp::endpoint Captain::local_endpoint() const noexcept
  {
    const auto& bound{_listener.local_endpoint()};
    if (bound.address().is_v6())
    {
      return {asio::ip::address_v6::loopback(), bound.port()};
    }
    return {asio::ip::address_v4::loopback(), bound.port()};
  }

  Uuid Captain::local_token() const noexcept
  {
    return _local_token;
  }

  void Captain::online(std::shared_ptr<tcp::Session> session)
  {
    _upstream = std::move(session);
    if (!_started)
    {
      _started = true;
      _listener.listen([weak{weak_from_this()}](asio::ip::tcp::socket socket)
      {
        if (const auto self{weak.lock()})
        {
          self->accept(std::move(socket));
        }
      });
      tick();
    }
    for (auto& [key, entry] : _entries)
    {
      if (!_upstream)
      {
        return;
      }
      register_key(key, entry);
    }
    report();
  }

  bool Captain::restored() const noexcept
  {
    return _upstream && std::ranges::all_of(_entries, [](const auto& item) { return item.second.active; });
  }

  void Captain::offline() noexcept
  {
    _upstream.reset();
    _tokens.clear();
    for (auto& [key, entry] : _entries)
    {
      entry.active = false;
      entry.checking = false;
    }
  }

  void Captain::report()
  {
    if (_upstream)
    {
      send(*_upstream, message::CaptainStatus{Uuid::generate(), message::Admission::kReport, _used});
    }
  }

  void Captain::accept(asio::ip::tcp::socket socket)
  {
    if (!_upstream || _peers.size() >= _slots + 1)
    {
      return;
    }
    const auto weak{weak_from_this()};
    const auto id{++_next};
    auto session{tcp::Session::start(std::move(socket),
      [weak, id](tcp::Session& connection, std::unique_ptr<message::Message> msg)
      {
        if (const auto self{weak.lock()})
        {
          try
          {
            self->downstream(id, connection, *msg);
          }
          catch (const std::exception&)
          {
            connection.close();
          }
        }
      },
      [weak, id](boost::system::error_code)
      {
        if (const auto self{weak.lock()})
        {
          self->detach(id);
        }
      }, {.buffer_budget = _budget}, [weak, id]
      {
        if (const auto self{weak.lock()}; self && self->_peers.at(id).admitted)
        {
          self->_hub.resume(id);
          self->schedule();
        }
      })};
    _peers.emplace(id, Peer{std::move(session), Clock::now() + 3s});
  }

  void Captain::detach(const Id id)
  {
    const auto peer{_peers.extract(id)};
    if (!peer || !peer.mapped().admitted)
    {
      return;
    }
    _hub.detach(id);
    for (auto& [key, entry] : _entries)
    {
      entry.awaiting.erase(id);
    }
    if (!peer.mapped().local)
    {
      --_used;
      report();
    }
    schedule();
  }

  void Captain::downstream(const Id id, tcp::Session& session, const message::Message& msg)
  {
    auto& peer{_peers.at(id)};
    if (!peer.admitted)
    {
      auto token{_tokens.extract(msg.uuid())};
      const bool local{msg.uuid() == _local_token && !_local_joined};
      if (!_upstream || msg.type() != MessageType::kMemberHello || Clock::now() >= peer.deadline ||
          (!local && (!token || token.mapped() <= Clock::now() || _used >= _slots)))
      {
        session.close();
        return;
      }
      peer.local = local;
      peer.admitted = true;
      _hub.attach(id, peer.session);
      if (local)
      {
        _local_joined = true;
      }
      else
      {
        send(*_upstream, message::CaptainStatus{msg.uuid(), message::Admission::kConsumed, ++_used});
      }
      send(session, message::MemberWelcome{msg.uuid()});
      return;
    }
    switch (msg.type())
    {
    case MessageType::kSubscribeRequest:
      subscribe(id, static_cast<const message::SubscribeRequest&>(msg));
      break;
    case MessageType::kUnsubscribeRequest:
    {
      const auto& request{static_cast<const message::UnsubscribeRequest&>(msg)};
      const Key key{request.application_name(), request.key()};
      _hub.unsubscribe(id, key);
      if (const auto it{_entries.find(key)}; it != _entries.end())
      {
        it->second.awaiting.erase(id);
      }
      release_unused();
      send(session, message::UnsubscribeResponse{msg.uuid(), true});
      break;
    }
    case MessageType::kDispatchResponse:
      _hub.acknowledge(id, msg.uuid(), static_cast<const message::DispatchResponse&>(msg).success());
      break;
    case MessageType::kHeartbeatRequest:
      send(session, message::HeartbeatResponse{msg.uuid(), true});
      break;
    default:
      session.close();
      return;
    }
    schedule();
  }

  void Captain::register_key(const Key& key, Interest& entry)
  {
    entry.registration = Uuid::generate();
    entry.deadline = Clock::now() + 8s;
    const auto* known{_cache.find(key)};
    send(*_upstream, message::SubscribeRequest{entry.registration, key.first, key.second,
                                               known ? std::optional{known->revision()} : std::nullopt});
  }

  void Captain::subscribe(const Id id, const message::SubscribeRequest& request)
  {
    const Key key{request.application_name(), request.key()};
    const auto session{_peers.at(id).session};
    if (!_entries.contains(key) && _entries.size() >= _max_keys)
    {
      send(*session, message::RetryResponse{request.uuid()});
      return;
    }
    if (!_upstream)
    {
      send(*session, message::SubscribeResponse{request.uuid(), SubscribeStatus::kServerBusy});
      return;
    }
    const auto status{_hub.subscribe(id, key, request.known())};
    if (status != SubscribeStatus::kAccepted)
    {
      send(*session, message::SubscribeResponse{request.uuid(), status});
      return;
    }
    auto [it, first]{_entries.try_emplace(key)};
    auto& entry{it->second};
    entry.awaiting.insert_or_assign(id, Registration{request.uuid(), request.known() ? request.known()->observed() : 0});
    if (first)
    {
      register_key(key, entry);
    }
    else if (entry.active)
    {
      reconcile(key);
    }
  }

  void Captain::release_unused()
  {
    for (auto it{_entries.begin()}; it != _entries.end();)
    {
      const auto& key{it->first};
      if (_hub.interested(key))
      {
        ++it;
        continue;
      }
      _cache.erase(key);
      if (_upstream)
      {
        send(*_upstream, message::UnsubscribeRequest{Uuid::generate(), key.first, key.second});
      }
      it = _entries.erase(it);
    }
  }

  void Captain::reconcile(const Key& key, const bool checked)
  {
    auto& entry{_entries.at(key)};
    const auto* state{_cache.find(key)};
    if (!entry.active || !state)
    {
      return;
    }
    // Each subscriber has its own observation fence. A late joiner must
    // never block an existing subscriber or force the whole group to leave.
    const auto observed{state->revision().observed()};
    auto pending{std::exchange(entry.awaiting, {})};
    for (const auto& [id, registration] : pending)
    {
      const auto peer{_peers.find(id)};
      if (peer == _peers.end())
      {
        continue;
      }
      if (registration.observed <= observed)
      {
        send(*peer->second.session, message::SubscribeResponse{registration.request, SubscribeStatus::kAccepted});
      }
      else if (checked)
      {
        _hub.unsubscribe(id, key);
        send(*peer->second.session, message::RetryResponse{registration.request});
      }
      else
      {
        entry.awaiting.emplace(id, registration);
      }
    }
    _hub.wake(key);
    schedule();
    if (entry.awaiting.empty() || entry.checking)
    {
      return;
    }
    entry.checking = true;
    _requests->send(message::GetRequest{Uuid::generate(), key.first, key.second}, MessageType::kGetResponse,
      [weak{weak_from_this()}, key, generation{entry.registration}]
      (const boost::system::error_code error, const message::Message* reply)
      {
        const auto self{weak.lock()};
        if (!self)
        {
          return;
        }
        const auto it{self->_entries.find(key)};
        if (it == self->_entries.end() || !it->second.active || it->second.registration != generation)
        {
          return;
        }
        it->second.checking = false;
        if (!error && !self->_cache.store(static_cast<const message::GetResponse&>(*reply).state()))
        {
          self->retry_direct(key);
          return;
        }
        self->reconcile(key, true);
      });
  }

  void Captain::retry_direct(const Key& key)
  {
    for (const auto id : _hub.recipients(key))
    {
      if (const auto it{_peers.find(id)}; it != _peers.end())
      {
        send(*it->second.session, message::RetryResponse{Uuid::generate()});
      }
    }
  }

  bool Captain::refresh(const Key& key, const entity::ConfigurationState& state)
  {
    if (!_cache.store(state))
    {
      retry_direct(key);
      return false;
    }
    reconcile(key);
    return true;
  }

  void Captain::receive(const message::Message& msg)
  {
    if (!_upstream)
    {
      return;
    }
    switch (msg.type())
    {
    case MessageType::kMemberAdmission:
      if (_tokens.size() + _used < _slots)
      {
        _tokens.emplace(msg.uuid(), Clock::now() + 5s);
        send(*_upstream, message::CaptainStatus{msg.uuid(), message::Admission::kReady, _used});
      }
      break;
    case MessageType::kDispatchRequest:
    {
      const auto& state{static_cast<const message::DispatchRequest&>(msg).state()};
      const Key key{state.application_name(), state.key()};
      const auto it{_entries.find(key)};
      const bool accepted{it == _entries.end() || (it->second.active && refresh(key, state))};
      if (_upstream)
      {
        send(*_upstream, message::DispatchResponse{msg.uuid(), accepted});
      }
      break;
    }
    case MessageType::kSubscribeResponse:
    case MessageType::kWrongShardResponse:
    case MessageType::kRetryResponse:
    {
      const auto it{std::ranges::find_if(_entries, [&](const auto& item)
      {
        return item.second.registration == msg.uuid();
      })};
      if (it == _entries.end())
      {
        break; // A cancelled registration, possibly followed by a new generation.
      }
      auto& [key, entry]{*it};
      if (msg.type() == MessageType::kRetryResponse)
      {
        _upstream->close();
        return;
      }
      if (msg.type() == MessageType::kSubscribeResponse &&
          static_cast<const message::SubscribeResponse&>(msg).status() == SubscribeStatus::kAccepted)
      {
        entry.active = true;
        reconcile(key);
        break;
      }
      // Let the original server report capacity or routing failures directly.
      retry_direct(key);
      break;
    }
    case MessageType::kUnsubscribeResponse:
    case MessageType::kHeartbeatResponse:
      break;
    default:
      _upstream->close();
    }
  }

  void Captain::schedule()
  {
    if (_scheduled)
    {
      return;
    }
    _scheduled = true;
    asio::post(_timer.get_executor(), [weak{weak_from_this()}]
    {
      if (const auto self{weak.lock()})
      {
        self->_scheduled = false;
        self->release_unused();
        self->_hub.dispatch_ready();
      }
    });
  }

  void Captain::tick()
  {
    const auto now{Clock::now()};
    std::erase_if(_tokens, [now](const auto& item) { return item.second <= now; });
    for (auto it{_peers.begin()}; it != _peers.end();)
    {
      const auto& peer{(it++)->second};
      if (!peer.admitted && peer.deadline <= now)
      {
        const auto session{peer.session};
        session->close();
      }
    }
    _hub.expire();
    if (_hub.has_ready())
    {
      schedule();
    }
    if (_upstream)
    {
      const auto session{_upstream};
      if (now - session->last_received() >= 3 * _heartbeat ||
          std::ranges::any_of(_entries, [now](const auto& item)
          {
            return !item.second.active && item.second.deadline <= now;
          }))
      {
        session->close();
      }
      else if (now - session->last_enqueued() >= _heartbeat)
      {
        send(*session, message::HeartbeatRequest{Uuid::generate()});
      }
    }
    _timer.expires_after(std::min<Clock::duration>(250ms, _heartbeat));
    _timer.async_wait([weak{weak_from_this()}](const boost::system::error_code error)
    {
      if (const auto self{weak.lock()}; self && !error)
      {
        self->tick();
      }
    });
  }
}
