#pragma once

namespace nuraft
{
  struct asio_service_options;
}

namespace cipple::raft
{
  struct RaftOptions;
  class RaftStateManager;

  nuraft::asio_service_options make_rpc_options(const RaftOptions& options, const RaftStateManager& state);
}
