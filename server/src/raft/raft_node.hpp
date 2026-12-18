#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

namespace cipple::raft
{
  class ConfigurationMachine;
  struct RaftOptions;

  // Retaining a response keeps its bytes charged against this node's reply
  // window until the I/O thread consumes it.
  using Response = std::shared_ptr<const std::vector<std::uint8_t>>;
  using Completion = std::function<void(Response)>;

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
    std::uint64_t apply_lag() const noexcept;
    void stop() noexcept;

  private:
    class Impl;

    std::unique_ptr<Impl> _impl;
  };
}
