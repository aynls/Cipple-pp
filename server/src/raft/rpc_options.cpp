#include "raft/rpc_options.hpp"

#include "binary/buffer_writer.hpp"
#include "raft/raft_persistence.hpp"
#include "raft/sha256.hpp"
#include "tcp/cluster_endpoint.hpp"

#include <libnuraft/asio_service.hxx>

#include <algorithm>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>

namespace cipple::raft
{
  namespace
  {
    // This guards against configuration mistakes. It is not authentication.
    std::string group_identity(const RaftOptions& options, const RaftStateManager& state)
    {
      tcp::BufferWriter writer;
      writer.write_string("Cipple++/2");
      writer.write_i64(options.configuration_limits.max_keys);
      writer.write_i64(options.configuration_limits.max_bytes);
      writer.write_bool(options.shard_binding.has_value());
      if (options.shard_binding)
      {
        writer.write_u32(options.shard_binding->shard_id);
        writer.write_string(options.shard_binding->layout_identity);
      }
      for (const auto& member : state.members())
      {
        writer.write_i32(member.id);
        writer.write_string(tcp::format_cluster_endpoint(member.endpoint));
      }
      const auto digest{sha256(writer.bytes())};
      return {reinterpret_cast<const char*>(digest.data()), digest.size()};
    }
  }

  nuraft::asio_service_options make_rpc_options(const RaftOptions& options, const RaftStateManager& state)
  {
    nuraft::asio_service_options rpc;
    rpc.thread_pool_size_ = 2;
    rpc.max_incoming_sessions_ = options.incoming_session_limit();
    rpc.incoming_rpc_timeout_ms_ = options.rpc_timeout_ms;
    // 8 MiB batch hint + one final 16 MiB frame + NuRaft metadata.
    rpc.max_incoming_payload_bytes_ = kMaxRpcPayloadBytes;
    rpc.crc_on_entire_message_ = true;

    const auto identity{group_identity(options, state)};
    rpc.write_req_meta_ = rpc.write_resp_meta_ = [identity](const auto&) { return identity; };
    rpc.read_req_meta_ = rpc.read_resp_meta_ =
      [identity, members{state.members()}, self{options.node_id}, warning{std::make_shared<std::once_flag>()}]
      (const nuraft::asio_service_meta_cb_params& call, const std::string& remote)
    {
      // NuRaft supplies the original request's source/destination for both callbacks.
      const auto local_id{call.resp_ ? call.src_id_ : call.dst_id_};
      const auto peer_id{call.resp_ ? call.dst_id_ : call.src_id_};
      if (remote == identity && local_id == self && peer_id != self
          && std::ranges::find(members, peer_id, &RaftMember::id) != members.end())
      {
        return true;
      }
      std::call_once(*warning, [peer_id]
      {
        std::cerr << "Rejected Raft peer " << peer_id
                  << ". Check membership, shard layout, configuration limits and protocol version.\n";
      });
      return false;
    };
    return rpc;
  }
}
