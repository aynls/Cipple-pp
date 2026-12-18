#pragma once
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/system/error_code.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

#include "entity/configuration_state.hpp"
#include "entity/configuration_write.hpp"
#include "subscription/subscription.hpp"
#include "uuid.hpp"

namespace boost::asio
{
  class io_context;
}

namespace cipple::message
{
  class DispatchRequest;
  class Message;
  enum class MessageType : std::uint8_t;
}

namespace cipple::tcp
{
  class Connector;
  class Session;
}

namespace cipple::client
{
  class PendingRequests;
  class Membership;
  class RequestChannel;

  enum class ClientError
  {
    kWrongShard = 1,
    kClientBusy,
    kSubscriptionLimit,
    kServerBusy,
    kSubscriptionKeyTooLong,
  };

  boost::system::error_code make_error_code(ClientError error) noexcept;

  struct ClientHandlers
  {
    std::function<void()> on_connected;
    std::function<void(boost::system::error_code)> on_disconnected;
    // Optional diagnostic when an application callback rejects a state or throws.
    std::function<void(const entity::ConfigurationState&)> on_rejected;
  };

  struct ClientOptions
  {
    std::chrono::steady_clock::duration request_timeout{std::chrono::seconds{10}};
    std::chrono::steady_clock::duration connect_timeout{std::chrono::seconds{5}};
    // Default to 5 s of outbound inactivity. Close after three intervals
    // without any complete inbound frame, even if requests are still sent.
    std::chrono::steady_clock::duration heartbeat_interval{std::chrono::seconds{5}};
    bool relay_member{false};
    std::optional<std::uint16_t> relay_port;
    std::uint16_t relay_slots{16};
    // Shared by downstream sessions, independent of the upstream connection.
    std::size_t max_relay_buffer_bytes{64u << 20};
    std::size_t max_cache_bytes{64u << 20};
    // Count desired subscriptions even while disconnected or waiting for capacity.
    std::size_t max_subscriptions{entity::kDefaultSubscriptionsPerConnection};
    std::size_t max_subscription_key_bytes{entity::kDefaultSubscriptionKeyBytes};

    std::size_t max_pending_requests{256};
    std::size_t max_pending_bytes{32 * 1024 * 1024};

    bool shuffle_replicas{true};
    // Optional shard-local node IDs for leader hints. Only supplied endpoints may be dialled.
    std::map<std::uint32_t, boost::asio::ip::tcp::endpoint> members;

    void validate() const;
  };

  struct WriteOptions
  {
    entity::WriteCondition condition;
    // Reuse a UUIDv7 for retries. Leave unset to timestamp a new write at invocation.
    std::optional<Uuid> request_id;
  };

  // Use on one I/O thread. Only the subscription application callback may throw.
  class Client final : public std::enable_shared_from_this<Client>
  {
  public:
    // A subscription refusal carries its specific ClientError and false.
    using StatusHandler = std::function<void(boost::system::error_code, bool)>;
    // Inspect the result only when the error code is empty.
    using WriteHandler = std::function<void(boost::system::error_code, entity::WriteResult)>;
    // The state is borrowed during the callback, null only on errors.
    using GetHandler = std::function<void(boost::system::error_code, const entity::ConfigurationState*)>;

    static std::shared_ptr<Client> start(boost::asio::io_context& context,
                                         const boost::asio::ip::tcp::endpoint& endpoint,
                                         ClientHandlers handlers = {}, ClientOptions options = {});
    // Shuffle once by default, then rotate through this shard on failure.
    static std::shared_ptr<Client> start_any(boost::asio::io_context& context,
                                             std::vector<boost::asio::ip::tcp::endpoint> endpoints,
                                             ClientHandlers handlers = {}, ClientOptions options = {});
    ~Client() noexcept;

    bool is_connected() const noexcept;
    std::optional<boost::asio::ip::tcp::endpoint> remote_endpoint() const noexcept;
    void stop();

    // After an uncertain write, reuse its UUID and original content on the same cluster.
    void put(std::string application_name, std::string key, std::string value, WriteHandler on_done,
             WriteOptions options = {});
    void erase(std::string application_name, std::string key, WriteHandler on_done, WriteOptions options = {});
    void get(std::string application_name, std::string key, GetHandler on_done);

    // Register once, even before connecting. The SDK restores the last accepted
    // revision after a disconnect. on_registered reports each registration.
    // Capacity errors (kClientBusy, kServerBusy) keep the watch for retry.
    void subscribe(std::string application_name, std::string key, Subscription::Handler apply,
                   StatusHandler on_registered = {});
    void unsubscribe(std::string application_name, std::string key, StatusHandler on_done);

  private:
    struct Watch
    {
      Subscription subscription;
      StatusHandler on_registered;
      bool active{false};
      std::uint64_t retry_order{0};
    };

    Client(boost::asio::io_context& context, ClientHandlers handlers, ClientOptions options);

    void connected(const std::shared_ptr<tcp::Session>& session);
    void reset_session();
    void disconnected(boost::system::error_code reason);
    void schedule_heartbeat();
    void check_heartbeat(tcp::Session& session);
    void on_message(tcp::Session& session, const message::Message& message);
    void register_watch(const entity::ConfigKey& topic, const std::shared_ptr<Watch>& watch, bool retry = false);
    void watch_registered(const entity::ConfigKey& topic, const std::shared_ptr<Watch>& watch, bool retry,
                          boost::system::error_code error, const message::Message* response);
    void schedule_watch_retry(bool backoff);
    void retry_next_watch();
    void restore_watches();
    void send_request(const message::Message& request, message::MessageType response,
                      std::function<void(boost::system::error_code, const message::Message*)> handler);
    void deliver(tcp::Session& session, const message::DispatchRequest& dispatch);

    boost::asio::io_context& _context;
    ClientHandlers _handlers;
    const ClientOptions _options;
    std::optional<Uuid> _heartbeat_id;
    std::optional<boost::asio::steady_timer> _heartbeat_timer;
    std::optional<boost::asio::steady_timer> _watch_retry;
    std::chrono::milliseconds _retry_delay{0};
    std::uint64_t _retry_order{0};
    std::shared_ptr<PendingRequests> _requests;
    std::map<entity::ConfigKey, std::shared_ptr<Watch>> _watches;
    std::shared_ptr<tcp::Session> _session;
    std::shared_ptr<tcp::Connector> _connector;
    std::shared_ptr<Membership> _group;
    std::vector<boost::asio::ip::tcp::endpoint> _replicas;
    std::shared_ptr<RequestChannel> _rpc;
  };
}

namespace boost::system
{
  template <>
  struct is_error_code_enum<cipple::client::ClientError> : std::true_type
  {
  };
}
