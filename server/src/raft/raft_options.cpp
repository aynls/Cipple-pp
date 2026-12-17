#include "raft/raft_options.hpp"

#include <algorithm>
#include <set>
#include <stdexcept>

#include "tcp/cluster_endpoint.hpp"

namespace cipple::raft
{
  std::size_t RaftOptions::incoming_session_limit() const noexcept
  {
    return max_incoming_sessions.value_or(std::max<std::size_t>(8, members.size() * 2));
  }

  void RaftOptions::validate() const
  {
    configuration_limits.validate();
    if (node_id <= 0 || members.empty())
    {
      throw std::invalid_argument{"Raft requires a positive node id and a nonempty membership"};
    }
    std::set<std::int32_t> ids;
    std::set<boost::asio::ip::tcp::endpoint> endpoints;
    for (const auto& member : members)
    {
      if (member.id <= 0 || !ids.insert(member.id).second)
      {
        throw std::invalid_argument{"Raft member ids must be positive and unique"};
      }
      if (!tcp::is_unicast_ipv4(member.endpoint.address()))
      {
        throw std::invalid_argument{"Expected a unicast IPv4 address for Raft member " + std::to_string(member.id)};
      }
      if (members.size() > 1 && !member.endpoint.port())
      {
        throw std::invalid_argument{"Raft port 0 is only valid in a single-node configuration"};
      }
      if (!endpoints.insert(member.endpoint).second)
      {
        throw std::invalid_argument{"Duplicate Raft endpoint " + tcp::format_cluster_endpoint(member.endpoint)};
      }
    }
    if (!ids.contains(node_id))
    {
      throw std::invalid_argument{"Raft membership must contain this node"};
    }
    if (shard_binding && shard_binding->layout_identity.empty())
    {
      throw std::invalid_argument{"Raft shard layout identity must not be empty"};
    }
    if (snapshot_distance <= 0)
    {
      throw std::invalid_argument{"Raft snapshot distance must be positive"};
    }
    if (!rpc_timeout_ms || !incoming_session_limit())
    {
      throw std::invalid_argument{"Raft RPC timeout and connection limit must be positive"};
    }
    if (incoming_session_limit() < members.size() - 1)
    {
      throw std::invalid_argument{"Raft connection limit must allow a connection from every other member"};
    }
  }
}
