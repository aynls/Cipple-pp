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
#include <unordered_map>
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
  class RelayPeers;

  enum class ClientError
  {
    kWrongShard = 1,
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
    std::optional<std::chrono::steady_clock::duration> heartbeat_interval{std::nullopt};
    bool relay_member{false};
    std::optional<std::uint16_t> relay_port;
    std::uint16_t relay_slots{16};
    // Count desired subscriptions even while disconnected or waiting for capacity.
    std::size_t max_subscriptions{entity::kDefaultSubscriptionsPerConnection};
    std::size_t max_subscription_key_bytes{entity::kDefaultSubscriptionKeyBytes};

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
                                         const boost::asio::ip::tcp::endpoint& endpoint, ClientHandlers handlers = {});
    // Starts at the first endpoint. A connection failure or loss advances through the list.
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
    // kServerBusy keeps the watch and retries only this key with backoff.
    void subscribe(std::string application_name, std::string key, Subscription::Handler apply,
                   StatusHandler on_registered = {});
    void unsubscribe(std::string application_name, std::string key, StatusHandler on_done);

  private:
    using ResponseHandler = std::function<void(boost::system::error_code, const message::Message *)>;

    struct Watch
    {
      Subscription subscription;
      StatusHandler on_registered;
      bool active{false};
      std::unique_ptr<boost::asio::steady_timer> retry;
      std::chrono::milliseconds retry_delay{0};
    };

    struct PendingResponse
    {
      message::MessageType type;
      ResponseHandler on_done;
      std::uint64_t generation;
      boost::asio::steady_timer deadline;
      std::shared_ptr<const std::vector<std::uint8_t>> frame;
      bool retryable;
      bool in_flight{false};
    };

    Client(boost::asio::io_context& context, ClientHandlers handlers, ClientOptions options);

    void send(const message::Message& request, message::MessageType response_type, ResponseHandler on_done);
    boost::system::error_code transmit(PendingResponse& pending) const;
    void transmit_pending();
    void schedule_heartbeat();
    void check_heartbeat(tcp::Session& session);
    void on_message(tcp::Session& session, const message::Message& message);
    void register_watch(const entity::ConfigKey& topic, const std::shared_ptr<Watch>& watch);
    void retry_watch(const entity::ConfigKey& topic, const std::shared_ptr<Watch>& watch);
    void restore_watches();
    void start_relay(const std::shared_ptr<tcp::Session>& session);
    void deliver(tcp::Session& session, const message::DispatchRequest& dispatch);
    void on_request_timeout(const Uuid& uuid, std::uint64_t generation);
    void fail_session_pending(boost::system::error_code reason);
    void fail_pending(boost::system::error_code reason);

    boost::asio::io_context& _context;
    ClientHandlers _handlers;
    const ClientOptions _options;
    std::chrono::steady_clock::duration _heartbeat_interval;
    std::optional<Uuid> _heartbeat_id;
    std::optional<boost::asio::steady_timer> _heartbeat_timer;
    std::uint64_t _request_generation{0};
    std::unordered_map<Uuid, PendingResponse> _pending;
    std::map<entity::ConfigKey, std::shared_ptr<Watch>> _watches;
    std::shared_ptr<tcp::Session> _session;
    std::shared_ptr<tcp::Connector> _connector;
    std::shared_ptr<RelayPeers> _relay;
  };
}

namespace boost::system
{
  template <>
  struct is_error_code_enum<cipple::client::ClientError> : std::true_type
  {
  };
}
