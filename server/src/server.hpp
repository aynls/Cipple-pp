#pragma once
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/steady_timer.hpp>

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>

#include "server_limits.hpp"
#include "membership/captain_registry.hpp"
#include "tcp/listener.hpp"

namespace cipple::message
{
  class Message;
}

namespace cipple::raft
{
  class ConfigurationMachine;
  class RaftNode;
  struct RaftOptions;
}

namespace cipple::tcp
{
  class BufferBudget;
  class Session;
}

namespace cipple::sharding
{
  class ShardLayout;
}

namespace cipple::subscription
{
  class SubscriptionHub;
}

namespace cipple::server
{

  struct ShardOwnership
  {
    std::uint32_t shard_id;
    std::shared_ptr<const sharding::ShardLayout> layout;
  };

  // Application sockets and subscriptions are owned by one I/O thread.
  // Raft persists and applies commands on its own threads before posting a reply.
  class Server final : public std::enable_shared_from_this<Server>
  {
  public:
    static std::shared_ptr<Server> start(boost::asio::io_context& context,
                                         const boost::asio::ip::tcp::endpoint& endpoint,
                                         const std::filesystem::path& database, raft::RaftOptions options,
                                         std::optional<ShardOwnership> shard = std::nullopt,
                                         ServerLimits limits = {});
    ~Server() noexcept;

    const boost::asio::ip::tcp::endpoint& local_endpoint() const noexcept;
    void stop() noexcept;

  private:
    class DatabaseLock;

    Server(boost::asio::io_context& context, const boost::asio::ip::tcp::endpoint& endpoint);

    void attach(boost::asio::ip::tcp::socket socket);
    void on_message(std::uint64_t connection_id, tcp::Session& session, const message::Message& message);
    std::optional<std::uint32_t> wrong_shard(const message::Message& message) const noexcept;
    void submit(tcp::Session& session, const message::Message& command);
    void schedule_dispatch() noexcept;
    void check_deadlines();
    CaptainRegistry::Capacity join_capacity() const noexcept;

    boost::asio::io_context& _context;
    std::unique_ptr<DatabaseLock> _database_lock;
    std::optional<ShardOwnership> _shard;
    std::shared_ptr<raft::ConfigurationMachine> _machine;
    std::shared_ptr<tcp::BufferBudget> _buffer_budget;
    std::unique_ptr<subscription::SubscriptionHub> _subscriptions;
    std::unique_ptr<raft::RaftNode> _raft;
    tcp::Listener _listener;
    boost::asio::steady_timer _deadline_timer;
    CaptainRegistry _captains;
    ServerLimits _limits;
    std::uint64_t _push_baseline{0};
    std::chrono::steady_clock::time_point _window_start{std::chrono::steady_clock::now()};
    std::uint64_t _next_connection_id{0};
    bool _dispatch_scheduled{false};
  };
}
