#include "subscription_hub.hpp"

#include <algorithm>
#include <iostream>
#include <stdexcept>

#include "protocol/subscription/dispatch_request.hpp"
#include "protocol/subscription/subscribe_response.hpp"
#include "protocol/frame_codec.hpp"
#include "tcp/session.hpp"

namespace cipple::subscription
{
  namespace
  {
    constexpr auto kDeliveryTimeout{std::chrono::seconds{2}};
    bool send_frame(tcp::Session& session, const tcp::EncodedFrame& frame) noexcept
    {
      try
      {
        return !session.async_send(frame);
      }
      catch (const std::exception& error)
      {
        std::cerr << "Subscription send failed: " << error.what() << '\n';
        return false;
      }
    }
  }

  SubscriptionHub::SubscriptionHub(Reader reader, const Limits limits) noexcept
    : _reader{std::move(reader)}, _limits{limits}
  {
  }

  bool SubscriptionHub::interested(const ConfigKey& key) const noexcept
  {
    return _subscribers.contains(key);
  }

  std::set<std::uint64_t> SubscriptionHub::recipients(const ConfigKey& key) const
  {
    const auto it{_subscribers.find(key)};
    return it == _subscribers.end() ? Recipients{} : it->second;
  }

  std::size_t SubscriptionHub::connection_count() const noexcept
  {
    return _connections.size();
  }

  std::size_t SubscriptionHub::subscription_count() const noexcept
  {
    return _subscription_count;
  }

  std::uint64_t SubscriptionHub::pushed_bytes() const noexcept
  {
    return _pushed_bytes;
  }

  bool SubscriptionHub::can_attach() const noexcept
  {
    return _connections.size() < _limits.max_connections;
  }

  void SubscriptionHub::attach(const ConnectionId id, std::shared_ptr<tcp::Session> session)
  {
    _connections.emplace(id, Connection{std::move(session)});
  }

  void SubscriptionHub::detach(const ConnectionId id) noexcept
  {
    const auto connection{_connections.find(id)};
    if (connection == _connections.end())
    {
      return;
    }
    auto& subscriptions{connection->second.subscriptions};
    while (!subscriptions.empty())
    {
      unsubscribe(id, subscriptions.begin()->first);
    }
    _connections.erase(connection);
  }

  void SubscriptionHub::stop() noexcept
  {
    while (!_connections.empty())
    {
      disconnect(_connections.begin()->first);
    }
  }

  void SubscriptionHub::disconnect(const ConnectionId id) noexcept
  {
    if (const auto connection{_connections.find(id)}; connection != _connections.end())
    {
      const auto session{connection->second.session};
      detach(id);
      session->close();
    }
  }

  message::SubscribeStatus SubscriptionHub::subscribe(const ConnectionId id, const ConfigKey& key,
                                                   const std::optional<entity::StateRevision> known)
  {
    using message::SubscribeStatus;
    if (!entity::key_fits(key, _limits.max_subscription_key_bytes))
    {
      return SubscribeStatus::kKeyTooLong;
    }

    auto& subscriptions{_connections.at(id).subscriptions};
    if (subscriptions.contains(key))
    {
      // Replacing an existing watch consumes no additional capacity, even at the limit.
      unsubscribe(id, key);
    }
    else if (subscriptions.size() >= _limits.max_subscriptions_per_connection)
    {
      return SubscribeStatus::kConnectionLimit;
    }
    else if (_subscription_count >= _limits.max_subscriptions)
    {
      return SubscribeStatus::kServerBusy;
    }

    subscriptions.emplace(key, Subscription{known, {}});
    ++_subscription_count;
    _subscribers[key].insert(id);
    _ready[key].insert(id);
    return SubscribeStatus::kAccepted;
  }

  void SubscriptionHub::unsubscribe(const ConnectionId id, const ConfigKey& key) noexcept
  {
    const auto connection{_connections.find(id)};
    if (connection != _connections.end())
    {
      auto& subscriptions{connection->second.subscriptions};
      if (const auto entry{subscriptions.find(key)}; entry != subscriptions.end())
      {
        connection->second.deferred.erase(key);
        if (const auto topic{_subscribers.find(key)}; topic != _subscribers.end())
        {
          topic->second.erase(id);
          if (topic->second.empty())
          {
            _subscribers.erase(topic);
          }
        }
        if (const auto ready{_ready.find(key)}; ready != _ready.end())
        {
          ready->second.erase(id);
          if (ready->second.empty())
          {
            _ready.erase(ready);
          }
        }
        subscriptions.erase(entry);
        --_subscription_count;
      }
    }
  }

  void SubscriptionHub::acknowledge(const ConnectionId id, const Uuid& reply_id, const bool success)
  {
    auto& subscriptions{_connections.at(id).subscriptions};
    const auto it{
      std::ranges::find_if(subscriptions, [&](const auto& entry)
      {
        return entry.second.pending && entry.second.pending->reply_id == reply_id;
      })
    };
    if (it == subscriptions.end())
    {
      return;
    }
    if (Clock::now() >= it->second.pending->deadline)
    {
      return;
    }
    auto& subscription{it->second};
    const auto revision{subscription.pending->revision};
    subscription.pending.reset();
    if (!success)
    {
      subscription.retry = true;
      subscription.retry_after = Clock::now() + subscription.backoff;
      subscription.backoff = std::min(subscription.backoff * 2, std::chrono::milliseconds{5000});
      return;
    }
    subscription.acknowledged = revision;
    subscription.retry = false;
    subscription.backoff = std::chrono::milliseconds{250};
    if (subscription.dirty)
    {
      _ready[it->first].insert(id);
    }
  }

  void SubscriptionHub::wake(const ConfigKey& key)
  {
    const auto topic{_subscribers.find(key)};
    if (topic == _subscribers.end())
    {
      return;
    }
    for (const auto id : topic->second)
    {
      auto& sub{*find_subscription(id, key)};
      if (sub.pending)
      {
        sub.dirty = true;
      }
      else if (sub.retry_after == Clock::time_point{})
      {
        _ready[key].insert(id);
      }
    }
  }

  void SubscriptionHub::wake_all()
  {
    for (const auto& [key, recipients] : _subscribers)
    {
      wake(key);
    }
  }

  bool SubscriptionHub::can_push(const Connection& connection, const std::size_t bytes) const noexcept
  {
    // Leave the other half of the socket queue for RPCs, heartbeats and control
    // messages. A single maximum frame can always start on an empty socket.
    const auto window{std::min(tcp::kDefaultMaxFrameLength + tcp::kFrameLengthPrefixSize,
                               _limits.max_buffer_bytes / 2)};
    const auto queued{connection.session->queued_bytes()};
    return connection.deferred.empty() && (!queued || queued + bytes <= window);
  }

  bool SubscriptionHub::defer(const ConnectionId id, const ConfigKey& key, const std::size_t bytes)
  {
    auto& connection{_connections.at(id)};
    if (can_push(connection, bytes))
    {
      return false;
    }
    connection.deferred.insert(key);
    return true;
  }

  void SubscriptionHub::resume(const ConnectionId id)
  {
    auto& deferred{_connections.at(id).deferred};
    for (const auto& key : deferred)
    {
      _ready[key].insert(id);
    }
    deferred.clear();
  }

  SubscriptionHub::Subscription* SubscriptionHub::find_subscription(const ConnectionId id,
                                                                const ConfigKey& key) noexcept
  {
    const auto connection{_connections.find(id)};
    if (connection == _connections.end())
    {
      return nullptr;
    }
    const auto entry{connection->second.subscriptions.find(key)};
    return entry == connection->second.subscriptions.end() ? nullptr : &entry->second;
  }

  bool SubscriptionHub::has_ready() const noexcept
  {
    return !_ready.empty();
  }

  void SubscriptionHub::dispatch_ready() noexcept
  {
    decltype(_ready) batch;
    batch.swap(_ready);
    for (auto& [key, recipients] : batch)
    {
      dispatch_group(key, recipients);
    }
  }

  void SubscriptionHub::dispatch_group(const ConfigKey& key, Recipients& recipients) noexcept
  {
    try
    {
      std::erase_if(recipients, [&](const ConnectionId id)
      {
        auto* sub{find_subscription(id, key)};
        return !sub || sub->pending || sub->retry_after != Clock::time_point{}
          || defer(id, key, 0);
      });
      if (recipients.empty())
      {
        return;
      }
      const auto current{_reader(key)};
      if (!current)
      {
        return; // An upstream subscription is still being established.
      }
      const auto& state{*current};
      std::erase_if(recipients, [&](const ConnectionId id)
      {
        auto* sub{find_subscription(id, key)};
        sub->dirty = false;
        return sub->acknowledged && (sub->acknowledged->observed() > state.revision().observed()
          || (!sub->retry && sub->acknowledged->modified() == state.revision().modified()));
      });
      const auto reply_id{Uuid::generate()};
      tcp::EncodedFrame frame;
      for (const auto id : recipients)
      {
        auto& sub{*find_subscription(id, key)};
        if (!frame)
        {
          frame = tcp::encode_frame_shared(message::DispatchRequest{reply_id, state});
        }
        if (defer(id, key, frame->size()))
        {
          continue;
        }
        if (!send_frame(*_connections.at(id).session, frame))
        {
          disconnect(id);
        }
        else
        {
          _pushed_bytes += frame->size();
          sub.pending = PendingDelivery{reply_id, state.revision(), Clock::now() + kDeliveryTimeout};
        }
      }
    }
    catch (const std::exception& error)
    {
      std::cerr << "State dispatch failed: " << error.what() << '\n';
      for (const auto id : recipients)
      {
        disconnect(id);
      }
    }
  }

  void SubscriptionHub::expire() noexcept
  {
    const auto now{Clock::now()};
    for (auto it{_connections.begin()}; it != _connections.end();)
    {
      auto& [id, connection] = *it++;
      if (now - connection.session->last_received() >= _limits.idle_timeout)
      {
        disconnect(id);
        continue;
      }
      for (auto& [key, sub] : connection.subscriptions)
      {
        if (sub.retry_after != Clock::time_point{} && sub.retry_after <= now)
        {
          sub.retry_after = {};
          _ready[key].insert(id);
        }
        if (!sub.pending || sub.pending->deadline > now)
        {
          continue;
        }
        disconnect(id);
        break;
      }
    }
  }
}
