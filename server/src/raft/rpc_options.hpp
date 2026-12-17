#pragma once
#include <cstddef>

namespace nuraft
{
  struct asio_service_options;
}

namespace cipple::raft
{
  inline constexpr std::size_t kMaxRpcPayloadBytes{32u << 20};

  struct RaftOptions;
  class RaftStateManager;

  nuraft::asio_service_options make_rpc_options(const RaftOptions& options, const RaftStateManager& state);
}
