#pragma once
#include <libnuraft/snapshot.hxx>
#include <libnuraft/state_machine.hxx>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>

#include "entity/configuration_state.hpp"
#include "storage/configuration_limits.hpp"

namespace cipple::storage
{
  class SqliteStorage;
}

namespace cipple::raft
{
  class SnapshotExporter;

  // Persistent state machine for committed application messages. Construct this
  // before RaftNode: construction synchronously reconciles any complete inbound
  // snapshot whose final chunk was already acknowledged but whose installation
  // was interrupted by a crash. If that pending image cannot be restored the
  // constructor throws and the node must remain closed.
  class ConfigurationMachine final : public nuraft::state_machine
  {
  public:
    // A full snapshot invalidates every subscribed key.
    using AppliedHandler = std::function<void(std::optional<entity::ConfigKey>)>;

    ConfigurationMachine(const std::filesystem::path& database, AppliedHandler on_applied,
                         storage::ConfigurationLimits limits = {}, std::optional<std::int64_t> expected_database_id = {});
    ~ConfigurationMachine() noexcept override;

    storage::SqliteStorage& reader() const noexcept;
    bool ready_for_append() const;
    bool wait_until_applied(std::uint64_t index, std::chrono::steady_clock::time_point deadline) const;
    void configure_checkpoints(std::int32_t distance, std::uint64_t applied_bytes);

    // Run outside NuRaft callbacks. refresh asks Raft for the current applied
    // index, term and membership if the previous checkpoint is already stale.
    void serve_snapshot_requests(std::stop_token stop, const std::function<void()>& refresh);
    // NuRaft can resume at a nonzero offset after this process has restarted.
    // Declining that RPC makes the sender reopen the transfer at object zero.
    bool begin_snapshot_object(const nuraft::snapshot& snapshot, nuraft::ulong object) noexcept;
    void expire_partial_snapshot(std::chrono::steady_clock::time_point now) noexcept;

    nuraft::ptr<nuraft::buffer> commit(nuraft::ulong log_idx, nuraft::buffer& data) override;
    nuraft::ptr<nuraft::buffer> pre_commit(nuraft::ulong log_idx, nuraft::buffer& data) override;
    void rollback(nuraft::ulong log_idx, nuraft::buffer& data) override;
    void commit_config(nuraft::ulong log_idx, nuraft::ptr<nuraft::cluster_config>& new_conf) override;

    void save_logical_snp_obj(nuraft::snapshot& s, nuraft::ulong& obj_id,
                              nuraft::buffer& data, bool is_first_obj, bool is_last_obj) override;
    bool apply_snapshot(nuraft::snapshot& s) override;
    int read_logical_snp_obj(nuraft::snapshot& s, void*& user_snp_ctx, nuraft::ulong obj_id,
                             nuraft::ptr<nuraft::buffer>& data_out, bool& is_last_obj) override;
    void free_user_snp_ctx(void*& user_snp_ctx) override;
    nuraft::ptr<nuraft::snapshot> last_snapshot() override;
    nuraft::ulong last_commit_index() override;
    void create_snapshot(nuraft::snapshot& s,
                         nuraft::async_result<bool>::handler_type& when_done) override;
    bool chk_create_snapshot() override;
    bool allow_leadership_transfer() override;

  private:
    struct IncomingSnapshot;

    void recover_pending_snapshot();
    void install_received_snapshot(const IncomingSnapshot& incoming);
    void load_checkpoint();
    void discard_incoming();
    void notify_applied(std::optional<entity::ConfigKey> key) const noexcept;
    void fail() noexcept;
    void ensure_open() const;

    const std::filesystem::path _database;
    AppliedHandler _on_applied;
    std::unique_ptr<storage::SqliteStorage> _writer;
    std::unique_ptr<storage::SqliteStorage> _reader;

    mutable std::mutex _apply_mutex;
    mutable std::condition_variable _progress;
    std::uint64_t _checkpoint_distance{1};
    std::uint64_t _bytes_since_checkpoint{0};
    std::mutex _snapshot_mutex;
    nuraft::ptr<nuraft::snapshot> _checkpoint;
    std::unique_ptr<SnapshotExporter> _exporter;
    std::unique_ptr<IncomingSnapshot> _incoming;
    std::atomic<std::uint64_t> _last_commit_index{0};
    std::atomic_bool _failed{false};
  };
}
