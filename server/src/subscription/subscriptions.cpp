#include "subscriptions.hpp"

#include <algorithm>
#include <iostream>
#include <stdexcept>

#include "protocol/subscription/dispatch_request.hpp"
#include "protocol/subscription/relay_messages.hpp"
#include "protocol/subscription/subscribe_response.hpp"
#include "server.hpp"
#include "storage/sqlite_storage.hpp"
#include "protocol/frame_codec.hpp"
#include "tcp/session.hpp"

namespace cipple::server
{
  namespace
  {
    constexpr auto kDeliveryTimeout{std::chrono::seconds{2}};
    constexpr auto kLinkTimeout{std::chrono::seconds{3}};
    constexpr auto kRetryDelay{std::chrono::seconds{5}};
    constexpr std::size_t kBranchMembers{8};
    constexpr std::size_t kMinimumRelayTargets{2};
    constexpr std::size_t kMinimumRelayBytes{1024};
    constexpr std::size_t kRecoveryQueueLimit{1024};
    constexpr std::size_t kRecoverySendBatch{64};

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

  Subscriptions::Subscriptions(storage::SqliteStorage& reader, const RelayRecoveryOptions recovery,
                               const ServerLimits limits) noexcept
    : _reader{reader}
      , _limits{limits}
      , _bytes_per_second{static_cast<double>(recovery.bytes_per_second)}
      , _burst_bytes{static_cast<double>(recovery.burst_bytes)}
      , _tokens{_burst_bytes}
      , _refill_at{Clock::now()}
  {
  }

  bool Subscriptions::can_attach() const noexcept
  {
    return _connections.size() < _limits.max_connections;
  }

  void Subscriptions::attach(const ConnectionId id, std::shared_ptr<tcp::Session> session, std::string address)
  {
    _connections.emplace(id, Connection{std::move(session), {}, std::move(address)});
  }

  void Subscriptions::advertise(const ConnectionId id, const std::uint16_t port, const std::uint16_t slots)
  {
    auto& connection{_connections.at(id)};
    if (connection.relay || !connection.subscriptions.empty())
    {
      throw std::invalid_argument{"relay advertisement must precede subscriptions"};
    }
    connection.relay = true;
    connection.port = port;
    connection.slots = slots;
  }

  void Subscriptions::detach(const ConnectionId id) noexcept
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

  void Subscriptions::stop() noexcept
  {
    _stopping = true;
    while (!_connections.empty())
    {
      disconnect(_connections.begin()->first);
    }
    _rounds.clear();
    _recovery_queue.clear();
    _recovery_due.reset();
  }

  void Subscriptions::disconnect(const ConnectionId id) noexcept
  {
    if (const auto connection{_connections.find(id)}; connection != _connections.end())
    {
      const auto session{connection->second.session};
      detach(id);
      session->close();
    }
  }

  message::SubscribeStatus Subscriptions::subscribe(const ConnectionId id, const ConfigKey& key,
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

    subscriptions.emplace(key, Subscription{known, {}, ++_next_subscription});
    ++_subscription_count;
    _subscribers[key].insert(id);
    _ready[key].insert(id);
    return SubscribeStatus::kAccepted;
  }

  void Subscriptions::enable_relay(const ConnectionId id, const ConfigKey& key)
  {
    auto* sub{find_subscription(id, key)};
    if (sub && _connections.at(id).relay)
    {
      join_branch(id, key, *sub);
    }
  }

  void Subscriptions::unsubscribe(const ConnectionId id, const ConfigKey& key) noexcept
  {
    const auto connection{_connections.find(id)};
    if (connection != _connections.end())
    {
      auto& subscriptions{connection->second.subscriptions};
      if (const auto entry{subscriptions.find(key)}; entry != subscriptions.end())
      {
        auto& subscription{entry->second};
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
        if (subscription.pending)
        {
          resolve_target(id, subscription);
        }
        if (subscription.queued)
        {
          recheck_recovery_head(id, subscription);
          std::erase_if(_recovery_queue, [&](const RecoveryTask& task)
          {
            return task.id == id && task.generation == subscription.generation;
          });
        }
        _recovery_waiters -= subscription.waiting;
        try
        {
          leave_branch(id, entry->first, subscription);
        }
        catch (const std::exception& error)
        {
          std::cerr << "Relay branch update failed: " << error.what() << '\n';
        }
        subscriptions.erase(entry);
        --_subscription_count;
      }
    }
  }

  void Subscriptions::resolve_target(const ConnectionId id, const Subscription& subscription) noexcept
  {
    // A cancelled target no longer holds a round open. Only active generations
    // participate in the captain's failure count at the deadline.
    if (const auto round{_rounds.find(subscription.pending->reply_id)}; round != _rounds.end())
    {
      for (auto& target : round->second.targets)
      {
        if (target.id == id && target.generation == subscription.generation)
        {
          target.resolved = true;
          break;
        }
      }
      if (std::ranges::all_of(round->second.targets, &RoundTarget::resolved))
      {
        _rounds.erase(round);
      }
    }
  }

  void Subscriptions::acknowledge(const ConnectionId id, const Uuid& reply_id, const bool success)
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
    resolve_target(id, subscription);
    const auto revision{subscription.pending->revision};
    subscription.pending.reset();
    if (!success)
    {
      // A rejected value is not a broken relay. Back off only this subscription.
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

  void Subscriptions::wake(const ConfigKey& key)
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
      else if (sub.queued)
      {
        // The old frame size no longer determines when the head can be sent.
        recheck_recovery_head(id, sub);
      }
      else if (!sub.waiting && sub.retry_after == Clock::time_point{})
      {
        _ready[key].insert(id);
      }
    }
  }

  void Subscriptions::wake_all()
  {
    for (const auto& [key, recipients] : _subscribers)
    {
      wake(key);
    }
  }

  bool Subscriptions::can_push(const Connection& connection, const std::size_t bytes) const noexcept
  {
    // Leave the other half of the socket queue for RPCs, heartbeats and control
    // messages. A single maximum frame can always start on an empty socket.
    const auto window{std::min(tcp::kDefaultMaxFrameLength + tcp::kFrameLengthPrefixSize,
                               _limits.max_buffer_bytes / 2)};
    const auto queued{connection.session->queued_bytes()};
    return connection.deferred.empty() && (!queued || queued + bytes <= window);
  }

  bool Subscriptions::defer(const ConnectionId id, const ConfigKey& key, const std::size_t bytes)
  {
    auto& connection{_connections.at(id)};
    if (can_push(connection, bytes))
    {
      return false;
    }
    connection.deferred.insert(key);
    return true;
  }

  void Subscriptions::resume(const ConnectionId id)
  {
    auto& deferred{_connections.at(id).deferred};
    for (const auto& key : deferred)
    {
      _ready[key].insert(id);
    }
    deferred.clear();
  }

  Subscriptions::Subscription* Subscriptions::find_subscription(const ConnectionId id,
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

  bool Subscriptions::send_control(const ConnectionId id, const message::Message& message) const noexcept
  {
    try
    {
      const auto connection{_connections.find(id)};
      return connection != _connections.end() && !connection->second.session->async_send(message);
    }
    catch (const std::exception& error)
    {
      std::cerr << "Relay control send failed: " << error.what() << '\n';
      return false;
    }
  }

  bool Subscriptions::can_captain(const ConnectionId id, const ConfigKey& key, const Clock::time_point now) noexcept
  {
    const auto& connection{_connections.at(id)};
    return connection.slots > connection.used_slots && !connection.address.empty()
      && find_subscription(id, key)->captain_after <= now;
  }

  void Subscriptions::join_branch(const ConnectionId id, const ConfigKey& key, Subscription& subscription)
  {
    auto& branches{_branches[key]};
    const auto now{Clock::now()};
    const bool candidate{can_captain(id, key, now)};
    auto selected{branches.end()};
    for (auto entry{branches.begin()}; entry != branches.end(); ++entry)
    {
      const auto& branch{entry->second};
      // Reserve a place for a captain in a branch that currently has none.
      const auto limit{kBranchMembers + (branch.captain != 0 || candidate)};
      if (branch.members.size() < limit)
      {
        if (selected == branches.end())
        {
          selected = entry;
        }
        if ((branch.captain == 0) == candidate)
        {
          selected = entry;
          break;
        }
      }
    }
    if (selected == branches.end())
    {
      selected = branches.try_emplace(++_next_branch).first;
    }
    selected->second.members.insert(id);
    subscription.branch = selected->first;
    maintain_branch(key, selected->second, now);
  }

  void Subscriptions::leave_branch(const ConnectionId id, const ConfigKey& key, Subscription& subscription)
  {
    if (!subscription.branch)
    {
      return;
    }
    auto topic{_branches.find(key)};
    auto entry{topic->second.find(subscription.branch)};
    auto& branch{entry->second};
    if (subscription.link)
    {
      drop_link(*subscription.link);
    }
    if (branch.captain == id)
    {
      retire_captain(key, branch);
    }
    branch.members.erase(id);
    if (branch.members.empty())
    {
      topic->second.erase(entry);
      if (topic->second.empty())
      {
        _branches.erase(topic);
      }
    }
    else if (!_stopping)
    {
      maintain_branch(key, branch, Clock::now());
    }
  }

  void Subscriptions::maintain_branch(const ConfigKey& key, Branch& branch, const Clock::time_point now)
  {
    if (branch.captain)
    {
      const auto& captain{_connections.at(branch.captain)};
      if (captain.used_slots == captain.slots && std::ranges::none_of(branch.members, [&](const auto id)
        {
          return find_subscription(id, key)->link.has_value();
        }))
      {
        branch.captain = 0;
        ++branch.epoch;
      }
    }
    if (!branch.captain)
    {
      const auto captain{std::ranges::find_if(branch.members, [&](const auto id)
      {
        return can_captain(id, key, now);
      })};
      if (captain == branch.members.end())
      {
        return;
      }
      branch.captain = *captain;
      ++branch.epoch;
    }
    auto& captain{_connections.at(branch.captain)};
    for (const auto id : branch.members)
    {
      if (captain.used_slots == captain.slots)
      {
        break;
      }
      auto& subscription{*find_subscription(id, key)};
      if (id == branch.captain || subscription.link || subscription.link_after > now)
      {
        continue;
      }
      const auto token{Uuid::generate()};
      _links.emplace(token, Link{key, branch.captain, id, LinkPhase::kAuthorizing, now + kLinkTimeout});
      ++captain.used_slots;
      subscription.link = token;
      if (!send_control(branch.captain, message::RelayRoute{token, key.first, key.second, {}, 0}))
      {
        drop_link(token, now + kRetryDelay);
      }
    }
  }

  void Subscriptions::retire_captain(const ConfigKey& key, Branch& branch)
  {
    find_subscription(branch.captain, key)->captain_after = Clock::now() + kRetryDelay;
    branch.captain = 0;
    ++branch.epoch;
    for (const auto id : branch.members)
    {
      auto& subscription{*find_subscription(id, key)};
      if (subscription.link)
      {
        drop_link(*subscription.link);
      }
      subscription.link_after = {};
    }
  }

  void Subscriptions::drop_link(const Uuid token, const Clock::time_point retry_after) noexcept
  {
    auto entry{_links.extract(token)};
    if (entry.empty())
    {
      return;
    }
    const auto& link{entry.mapped()};
    --_connections.at(link.captain).used_slots;
    if (auto* subscription{find_subscription(link.member, link.key)})
    {
      subscription->link.reset();
      subscription->link_after = retry_after;
    }
    if (!_stopping)
    {
      const message::RelayStatus revoked{token, false};
      send_control(link.captain, revoked);
      send_control(link.member, revoked);
    }
  }

  void Subscriptions::relay_status(const ConnectionId id, const Uuid& token, const bool ready)
  {
    const auto entry{_links.find(token)};
    if (entry == _links.end())
    {
      return;
    }
    auto& link{entry->second};
    if (id != link.captain && id != link.member)
    {
      return;
    }
    const auto now{Clock::now()};
    if (!ready || (link.phase != LinkPhase::kReady && now >= link.deadline))
    {
      drop_link(token, now + kRetryDelay);
    }
    else if (id == link.captain && link.phase == LinkPhase::kAuthorizing)
    {
      const auto& captain{_connections.at(id)};
      link.phase = LinkPhase::kConnecting;
      link.deadline = now + kLinkTimeout;
      if (!send_control(link.member, message::RelayRoute{
        token, link.key.first, link.key.second, captain.address, captain.port
      }))
      {
        drop_link(token, now + kRetryDelay);
      }
    }
    else if (id == link.member && link.phase == LinkPhase::kConnecting)
    {
      link.phase = LinkPhase::kReady;
      const auto& subscription{*find_subscription(id, link.key)};
      if (!subscription.retry)
      {
        recheck_recovery_head(id, subscription);
      }
    }
  }

  bool Subscriptions::needs_recovery(const ConnectionId id, const ConfigKey& key,
                                      const Subscription& subscription) const noexcept
  {
    if (subscription.retry)
    {
      return true;
    }
    if (!subscription.branch)
    {
      return false;
    }
    const auto& branch{_branches.at(key).at(subscription.branch)};
    return branch.captain != id && (!subscription.link || _links.at(*subscription.link).phase != LinkPhase::kReady);
  }

  bool Subscriptions::has_ready() const noexcept
  {
    return !_ready.empty() || (_recovery_due && *_recovery_due <= Clock::now());
  }

  std::optional<Subscriptions::Clock::time_point> Subscriptions::recovery_due() const noexcept
  {
    return _recovery_due;
  }

  void Subscriptions::dispatch_ready() noexcept
  {
    decltype(_ready) batch;
    batch.swap(_ready);
    for (auto& [key, recipients] : batch)
    {
      dispatch_group(key, recipients);
    }
    try
    {
      if (_recovery_due && *_recovery_due <= Clock::now())
      {
        drain_recovery();
      }
    }
    catch (const std::exception& error)
    {
      std::cerr << "Subscription recovery failed: " << error.what() << '\n';
    }
  }

  void Subscriptions::relay_group(const ConfigKey& key, const Recipients& recipients,
                                  const entity::ConfigurationState& state, const Uuid& reply_id,
                                  tcp::EncodedFrame& direct, Recipients& sent)
  {
    const auto topic{_branches.find(key)};
    if (topic == _branches.end())
    {
      return;
    }
    std::map<std::uint64_t, std::vector<RoundTarget>> batches;
    for (const auto id : recipients)
    {
      const auto* sub{find_subscription(id, key)};
      if (sub && sub->link
        && !needs_recovery(id, key, *sub))
      {
        batches[sub->branch].push_back({id, sub->generation});
      }
    }
    for (auto& [branch_id, targets] : batches)
    {
      if (targets.size() < kMinimumRelayTargets)
      {
        continue;
      }
      if (!direct)
      {
        direct = tcp::encode_frame_shared(message::DispatchRequest{reply_id, state});
      }
      if (direct->size() < kMinimumRelayBytes)
      {
        return;
      }
      auto& branch{topic->second.at(branch_id)};
      std::vector<Uuid> links;
      links.reserve(targets.size());
      for (const auto& target : targets)
      {
        links.push_back(*find_subscription(target.id, key)->link);
      }
      const auto captain{branch.captain};
      auto& captain_sub{*find_subscription(captain, key)};
      const bool deliver_local{recipients.contains(captain) && !captain_sub.retry};
      const auto attempt{Uuid::generate()};
      tcp::EncodedFrame frame;
      try
      {
        frame = tcp::encode_frame_shared(message::RelayDispatch{
          message::DispatchRequest{attempt, state},
          deliver_local, std::move(links)
        });
      }
      catch (const std::length_error&)
      {
        continue;
      }
      if (!can_push(_connections.at(captain), frame->size()))
      {
        continue; // A busy captain can still serve its branch in the next round.
      }
      if (!send_frame(*_connections.at(captain).session, frame))
      {
        retire_captain(key, branch);
        maintain_branch(key, branch, Clock::now());
        continue;
      }
      const auto deadline{Clock::now() + kDeliveryTimeout};
      const PendingDelivery pending{attempt, state.revision(), deadline};
      for (const auto& target : targets)
      {
        find_subscription(target.id, key)->pending = pending;
        sent.insert(target.id);
      }
      if (deliver_local)
      {
        captain_sub.pending = pending;
        sent.insert(captain);
      }
      _rounds.emplace(attempt, Round{key, branch_id, branch.epoch, deadline, std::move(targets)});
    }
  }

  void Subscriptions::dispatch_group(const ConfigKey& key, Recipients& recipients) noexcept
  {
    try
    {
      std::erase_if(recipients, [&](const ConnectionId id)
      {
        auto* sub{find_subscription(id, key)};
        return !sub || sub->pending || sub->queued || sub->waiting || sub->retry_after != Clock::time_point{}
          || defer(id, key, 0);
      });
      if (recipients.empty())
      {
        return;
      }
      const auto state{_reader.read_state(key.first, key.second)};
      std::erase_if(recipients, [&](const ConnectionId id)
      {
        auto* sub{find_subscription(id, key)};
        sub->dirty = false;
        return !sub->retry && sub->acknowledged && sub->acknowledged->modified() == state.revision().modified();
      });
      const auto reply_id{Uuid::generate()};
      tcp::EncodedFrame frame;
      Recipients relayed;
      relay_group(key, recipients, state, reply_id, frame, relayed);
      for (const auto id : recipients)
      {
        if (relayed.contains(id))
        {
          continue;
        }
        auto& sub{*find_subscription(id, key)};
        if (needs_recovery(id, key, sub))
        {
          enqueue_recovery(id, key, sub);
          continue;
        }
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

  void Subscriptions::enqueue_recovery(const ConnectionId id, const ConfigKey& key, Subscription& sub)
  {
    if (_recovery_queue.size() == kRecoveryQueueLimit)
    {
      sub.waiting = true;
      ++_recovery_waiters;
      return;
    }
    _recovery_queue.push_back({id, key, sub.generation});
    sub.queued = true;
    if (!_recovery_due)
    {
      _recovery_due = Clock::now();
    }
  }

  void Subscriptions::recheck_recovery_head(const ConnectionId id, const Subscription& subscription) noexcept
  {
    if (subscription.queued && !_recovery_queue.empty())
    {
      const auto& head{_recovery_queue.front()};
      if (head.id == id && head.generation == subscription.generation)
      {
        _recovery_due = Clock::now();
      }
    }
  }

  void Subscriptions::refill_recovery_queue()
  {
    if (!_recovery_waiters || _recovery_queue.size() == kRecoveryQueueLimit)
    {
      return;
    }
    for (auto& [id, connection] : _connections)
    {
      for (auto& [key, sub] : connection.subscriptions)
      {
        if (sub.waiting)
        {
          enqueue_recovery(id, key, sub);
          sub.waiting = false;
          --_recovery_waiters;
          if (!_recovery_waiters || _recovery_queue.size() == kRecoveryQueueLimit)
          {
            return;
          }
        }
      }
    }
  }

  void Subscriptions::drain_recovery()
  {
    for (std::size_t processed{0}; !_recovery_queue.empty() && processed < kRecoverySendBatch; ++processed)
    {
      const auto& task{_recovery_queue.front()};
      const auto id{task.id};
      auto* sub{find_subscription(id, task.key)};
      if (!sub || sub->generation != task.generation || sub->pending)
      {
        _recovery_queue.pop_front();
        continue;
      }
      if (!needs_recovery(id, task.key, *sub))
      {
        _ready[task.key].insert(id);
      }
      else
      {
        try
        {
          // Always reread after throttling. The missed state may have been superseded
          // or deleted, even if the client applied it and only its ACK was lost.
          const auto state{_reader.read_state(task.key.first, task.key.second)};
          const auto attempt{Uuid::generate()};
          const auto frame{tcp::encode_frame_shared(message::DispatchRequest{attempt, state})};
          if (defer(id, task.key, frame->size()))
          {
            sub->queued = false;
            _recovery_queue.pop_front();
            continue;
          }
          const auto now{Clock::now()};
          _tokens = std::min(_burst_bytes,
            _tokens + std::chrono::duration<double>{now - _refill_at}.count() * _bytes_per_second);
          _refill_at = now;
          const auto bytes{static_cast<double>(frame->size())};
          if (_tokens < bytes)
          {
            _recovery_due = now + std::chrono::ceil<Clock::duration>(
              std::chrono::duration<double>{(bytes - _tokens) / _bytes_per_second});
            refill_recovery_queue();
            return;
          }
          if (send_frame(*_connections.at(id).session, frame))
          {
            _tokens -= bytes;
            sub->dirty = false;
            sub->pending = PendingDelivery{attempt, state.revision(), Clock::now() + kDeliveryTimeout};
          }
          else
          {
            disconnect(id); // Detaching also removes the current queue entry.
            continue;
          }
        }
        catch (const std::exception& error)
        {
          std::cerr << "Subscription recovery failed: " << error.what() << '\n';
          disconnect(id);
          continue;
        }
      }
      sub->queued = false;
      _recovery_queue.pop_front();
    }
    refill_recovery_queue();
    _recovery_due = _recovery_queue.empty() ? std::nullopt : std::optional{Clock::now()};
  }

  void Subscriptions::finish_rounds(const Clock::time_point now)
  {
    for (auto entry{_rounds.begin()}; entry != _rounds.end();)
    {
      if (entry->second.deadline > now)
      {
        ++entry;
        continue;
      }
      const auto round{_rounds.extract(entry++)};
      const auto& batch{round.mapped()};
      const auto topic{_branches.find(batch.key)};
      if (topic == _branches.end())
      {
        continue;
      }
      const auto branch{topic->second.find(batch.branch)};
      if (branch == topic->second.end() || branch->second.epoch != batch.epoch)
      {
        continue;
      }
      std::size_t healthy{0};
      std::size_t missed{0};
      for (const auto& target : batch.targets)
      {
        const auto* sub{find_subscription(target.id, batch.key)};
        if (sub && sub->generation == target.generation)
        {
          ++healthy;
          missed += !target.resolved;
        }
      }
      if (missed > healthy / 2)
      {
        retire_captain(batch.key, branch->second);
        maintain_branch(batch.key, branch->second, now);
      }
    }
  }

  void Subscriptions::expire() noexcept
  {
    const auto now{Clock::now()};
    try
    {
      finish_rounds(now);
      for (auto it{_links.begin()}; it != _links.end();)
      {
        const auto& [token, link] = *it++;
        if (link.phase != LinkPhase::kReady && link.deadline <= now)
        {
          drop_link(token, now + kRetryDelay);
        }
      }
      for (auto& [key, branches] : _branches)
      {
        for (auto& [id, branch] : branches)
        {
          maintain_branch(key, branch, now);
        }
      }
    }
    catch (const std::exception& error)
    {
      std::cerr << "Relay branch update failed: " << error.what() << '\n';
    }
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
        if (!connection.relay)
        {
          disconnect(id);
          break;
        }
        sub.pending.reset();
        sub.retry = true;
        try
        {
          enqueue_recovery(id, key, sub);
        }
        catch (const std::exception& error)
        {
          std::cerr << "Enqueueing subscription recovery failed: " << error.what() << '\n';
          disconnect(id);
          break;
        }
      }
    }
  }
}
