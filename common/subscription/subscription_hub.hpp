#pragma once
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "entity/configuration_state.hpp"
#include "protocol/frame_codec.hpp"
#include "uuid.hpp"

namespace cipple::message
{
  class Message;
  enum class SubscribeStatus : std::uint8_t;
}

namespace cipple::tcp
{
  class Session;
}

namespace cipple::subscription
{
  using entity::ConfigKey;
  struct Limits
  {
    std::size_t max_connections;
    std::size_t max_subscriptions_per_connection;
    std::size_t max_subscriptions;
    std::size_t max_subscription_key_bytes;
    std::size_t max_buffer_bytes;
    std::chrono::milliseconds idle_timeout;
  };

  // All routing, delivery and ACK state belongs to the server's I/O thread.
  class SubscriptionHub final
  {
  public:
    using Reader = std::function<std::optional<entity::ConfigurationState>(const ConfigKey&)>;
    SubscriptionHub(Reader reader, Limits limits) noexcept;
    bool interested(const ConfigKey& key) const noexcept;
    std::set<std::uint64_t> recipients(const ConfigKey& key) const;

    std::size_t connection_count() const noexcept;
    std::size_t subscription_count() const noexcept;
    std::uint64_t pushed_bytes() const noexcept;
    bool can_attach() const noexcept;
    void attach(std::uint64_t id, std::shared_ptr<tcp::Session> session);
    void detach(std::uint64_t id) noexcept;
    void stop() noexcept;
    message::SubscribeStatus subscribe(std::uint64_t id, const ConfigKey& key,
                                       std::optional<entity::StateRevision> known);
    void unsubscribe(std::uint64_t id, const ConfigKey& key) noexcept;
    void acknowledge(std::uint64_t id, const Uuid& reply_id, bool success);
    void resume(std::uint64_t id);

    void wake(const ConfigKey& key);
    void wake_all();
    bool has_ready() const noexcept;
    void dispatch_ready() noexcept;
    void expire() noexcept;

  private:
    using Clock = std::chrono::steady_clock;
    using ConnectionId = std::uint64_t;
    using Recipients = std::set<ConnectionId>;

    struct PendingDelivery
    {
      Uuid reply_id;
      entity::StateRevision revision;
      Clock::time_point deadline;
    };

    struct Subscription
    {
      std::optional<entity::StateRevision> acknowledged;
      std::optional<PendingDelivery> pending;
      Clock::time_point retry_after{};
      std::chrono::milliseconds backoff{250};
      bool dirty{false};
      bool retry{false};
    };

    struct Connection
    {
      std::shared_ptr<tcp::Session> session;
      std::map<ConfigKey, Subscription> subscriptions;
      std::set<ConfigKey> deferred;
    };

    void disconnect(ConnectionId id) noexcept;
    bool can_push(const Connection& connection, std::size_t bytes) const noexcept;
    bool defer(ConnectionId id, const ConfigKey& key, std::size_t bytes);
    Subscription* find_subscription(ConnectionId id, const ConfigKey& key) noexcept;
    void dispatch_group(const ConfigKey& key, Recipients& recipients) noexcept;

    Reader _reader;
    const Limits _limits;
    std::uint64_t _pushed_bytes{0};
    std::size_t _subscription_count{0};
    std::unordered_map<ConnectionId, Connection> _connections;
    std::map<ConfigKey, Recipients> _subscribers;
    std::map<ConfigKey, Recipients> _ready;
  };
}
