#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "storage/configuration_limits.hpp"

namespace cipple::raft
{
  class ConfigurationMachine;

  // Retaining a response keeps its bytes charged against this node's reply
  // window until the I/O thread consumes it.
  using Response = std::shared_ptr<const std::vector<std::uint8_t>>;
  using Completion = std::function<void(Response)>;

  struct RaftMember
  {
    std::int32_t id;
    std::string endpoint;
  };

  struct ShardBinding
  {
    std::uint32_t shard_id;
    std::string layout_identity;
  };

  struct RaftOptions
  {
    std::int32_t node_id;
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

  // Owns one NuRaft server and the single worker that submits client commands
  // to it. submit() never runs replication or durable log I/O on the caller's
  // thread. An accepted completion is invoked exactly once before stop()
  // returns. A null response means rejected, not committed, timed out, uncertain,
  // or stopped. Calling stop() from inside a completion is not supported.
  class RaftNode final
  {
  public:
    RaftNode(const RaftOptions& options, std::shared_ptr<ConfigurationMachine> state_machine);
    ~RaftNode() noexcept;

    RaftNode(const RaftNode&) = delete;
    RaftNode& operator=(const RaftNode&) = delete;

    bool submit(std::vector<std::uint8_t> command, Completion completion);
    std::int32_t leader_id() const noexcept;
    void stop() noexcept;

  private:
    class Impl;

    std::unique_ptr<Impl> _impl;
  };
}
