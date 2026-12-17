#pragma once
#include <boost/asio/ip/tcp.hpp>

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

#include "storage/configuration_limits.hpp"

namespace cipple::raft
{
  struct RaftMember
  {
    std::int32_t id;
    boost::asio::ip::tcp::endpoint endpoint;
  };

  struct ShardBinding
  {
    std::uint32_t shard_id;
    std::string layout_identity;
  };

  struct RaftOptions
  {
    std::int32_t node_id{0};
    std::vector<RaftMember> members;
    std::filesystem::path database;
    std::int32_t snapshot_distance{256};
    std::optional<ShardBinding> shard_binding{};
    std::optional<std::size_t> max_incoming_sessions{};
    std::uint32_t rpc_timeout_ms{15'000};
    storage::ConfigurationLimits configuration_limits{};

    std::size_t incoming_session_limit() const noexcept;
    void validate() const;
  };
}
