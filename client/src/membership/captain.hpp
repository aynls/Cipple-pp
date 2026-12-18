#pragma once

#include <boost/asio/steady_timer.hpp>
#include <map>
#include <memory>
#include <optional>

#include "subscription/configuration_cache.hpp"
#include "subscription/subscription_hub.hpp"
#include "tcp/listener.hpp"

namespace cipple::tcp
{
  class BufferBudget;
}

namespace cipple::message
{
  class SubscribeRequest;
}

namespace cipple::client
{
  class RequestChannel;
  struct ClientOptions;

  class Captain final : public std::enable_shared_from_this<Captain>
  {
  public:
    Captain(boost::asio::io_context& context, bool ipv6, const ClientOptions& options,
            std::shared_ptr<RequestChannel> requests);
    ~Captain() noexcept;
    boost::asio::ip::tcp::endpoint local_endpoint() const noexcept;
    Uuid local_token() const noexcept;
    void online(std::shared_ptr<tcp::Session> session);
    bool restored() const noexcept;
    void offline() noexcept;
    void receive(const message::Message& message);

  private:
    using Clock = std::chrono::steady_clock;
    using Key = entity::ConfigKey;
    using Id = std::uint64_t;
    struct Peer
    {
      std::shared_ptr<tcp::Session> session;
      Clock::time_point deadline;
      bool admitted{false};
      bool local{false};
    };

    struct Registration
    {
      Uuid request;
      std::int64_t observed;
    };

    struct Interest
    {
      Uuid registration;
      bool active{false};
      bool checking{false};
      std::map<Id, Registration> awaiting;
      Clock::time_point deadline{};
    };

    void accept(boost::asio::ip::tcp::socket socket);
    void detach(Id id);
    void downstream(Id id, tcp::Session& session, const message::Message& message);
    void subscribe(Id id, const message::SubscribeRequest& request);
    void register_key(const Key& key, Interest& entry);
    void reconcile(const Key& key, bool checked = false);
    bool refresh(const Key& key, const entity::ConfigurationState& state);
    void release_unused();
    void retry_direct(const Key& key);
    void report();
    void schedule();
    void tick();

    const std::uint32_t _slots;
    const std::size_t _max_keys;
    const std::chrono::steady_clock::duration _heartbeat;
    const Uuid _local_token;
    tcp::Listener _listener;
    boost::asio::steady_timer _timer;
    std::shared_ptr<tcp::BufferBudget> _budget;
    std::shared_ptr<RequestChannel> _requests;
    std::shared_ptr<tcp::Session> _upstream;
    std::map<Uuid, Clock::time_point> _tokens;
    std::map<Id, Peer> _peers;
    std::map<Key, Interest> _entries;
    ConfigurationCache _cache;
    subscription::SubscriptionHub _hub;
    Id _next{0};
    std::uint32_t _used{0};
    bool _started{false};
    bool _scheduled{false};
    bool _local_joined{false};
  };
}
