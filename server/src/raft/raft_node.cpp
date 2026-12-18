#include "raft/raft_node.hpp"

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"
#include "protocol/cluster/not_leader_response.hpp"
#include "protocol/configuration/get_request.hpp"
#include "protocol/configuration/get_response.hpp"
#include "protocol/frame_codec.hpp"
#include "protocol/message_decoder.hpp"
#include "raft/configuration_machine.hpp"
#include "raft/raft_options.hpp"
#include "raft/raft_persistence.hpp"
#include "raft/rpc_options.hpp"
#include "storage/sqlite_storage.hpp"

#include <libnuraft/asio_service.hxx>
#include <libnuraft/buffer.hxx>
#include <libnuraft/cluster_config.hxx>
#include <libnuraft/context.hxx>
#include <libnuraft/delayed_task_scheduler.hxx>
#include <libnuraft/error_code.hxx>
#include <libnuraft/logger.hxx>
#include <libnuraft/raft_params.hxx>
#include <libnuraft/raft_server.hxx>
#include <libnuraft/rpc_cli_factory.hxx>
#include <libnuraft/rpc_listener.hxx>
#include <libnuraft/snapshot_sync_req.hxx>
#include <libnuraft/state_machine.hxx>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <exception>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>

namespace cipple::raft
{
  namespace
  {
    constexpr std::size_t kMaxPendingCommands{1024};
    constexpr std::size_t kMaxPendingBytes{64u << 20};
    constexpr std::size_t kMaxReplyBytes{64u << 20};
    constexpr std::int32_t kClientRequestTimeoutMs{3000};
    using Clock = std::chrono::steady_clock;

    // NuRaft's own warnings can be very noisy during a network partition, but
    // errors and fatal events generally indicate corruption or an unusable
    // local persistent store. Keep those visible without adding a logging
    // dependency to the application.
    class RaftEventLogger final : public nuraft::logger
    {
    public:
      int get_level() override
      {
        return 2;
      }

      void put_details(const int level, const char* source_file, const char* func_name,
                       const size_t line_number, const std::string& log_line) override
      {
        if (level > get_level())
        {
          return;
        }
        const std::lock_guard lock{_mutex};
        std::cerr << "NuRaft [" << level << "] " << source_file << ':' << line_number
                  << " " << func_name << ": " << log_line << '\n';
      }

    private:
      std::mutex _mutex;
    };

    void close_nuraft_part(const std::function<void()>& close) noexcept
    {
      try
      {
        close();
      }
      catch (const std::exception& error)
      {
        std::cerr << "Raft shutdown step failed: " << error.what() << '\n';
      }
      catch (...)
      {
      }
    }
  }

  class RaftNode::Impl
  {
  public:
    Impl(const RaftOptions& options, std::shared_ptr<ConfigurationMachine> state_machine)
      : _state{std::make_shared<SharedState>()}
        , _standalone{options.members.size() == 1}
        , _machine{state_machine}
    {
      if (!state_machine)
      {
        throw std::invalid_argument{"RaftNode needs a state machine"};
      }
      if (options.configuration_limits != state_machine->reader().limits())
      {
        throw std::invalid_argument{"Raft and state-machine configuration limits must agree"};
      }

      try
      {
        _state_manager = std::make_shared<RaftStateManager>(options, state_machine->reader().database_id());
        const auto log_store{std::static_pointer_cast<RaftLogStore>(_state_manager->load_log_store())};
        reconcile_checkpoint(*state_machine, *log_store);
        const auto checkpoint{state_machine->last_snapshot()};
        const auto prefix{checkpoint ? checkpoint->get_last_log_idx() : 0};
        state_machine->configure_checkpoints(options.snapshot_distance,
          log_store->payload_bytes_after(prefix, state_machine->last_commit_index()));
        _ready_for_append = [state_machine, log_store]
        {
          return state_machine->ready_for_append() && log_store->ready_for_append();
        };

        _logger = nuraft::cs_new<RaftEventLogger>();
        auto asio_options{make_rpc_options(options, *_state_manager)};
        _asio_service = nuraft::cs_new<nuraft::asio_service>(asio_options, _logger);

        if (!_standalone)
        {
          _listener = _asio_service->create_rpc_listener(_state_manager->self_port(), _logger);
          if (!_listener)
          {
            throw std::runtime_error{"Cannot open Raft RPC listener on port "
                                     + std::to_string(_state_manager->self_port())};
          }
        }

        nuraft::raft_params params;
        if (!_standalone)
        {
          // A large durable append or prefix deletion can take longer than
          // NuRaft's 250 ms default election minimum. Keep heartbeats at 125 ms.
          params.election_timeout_lower_bound_ = 1000;
          params.election_timeout_upper_bound_ = 1800;
        }
        // Ask the state machine after every commit. It checks both distance
        // and payload bytes, including the applied prefix recovered at startup.
        params.snapshot_distance_ = 1;
        // The checkpoint carries its own last term. Keeping its payload
        // would allow NuRaft to request a predecessor term already removed.
        params.reserved_log_items_ = 0;
        params.client_req_timeout_ = kClientRequestTimeoutMs;
        params.auto_forwarding_ = false;
        params.auto_adjust_quorum_for_small_cluster_ = false;
        params.parallel_log_appending_ = false;
        params.return_method_ = nuraft::raft_params::blocking;
        params.use_bg_thread_for_urgent_commit_ = true;

        nuraft::raft_server::init_options init;
        init.raft_callback_ = [state_mgr{_state_manager}, log_store, state{_state}, state_machine,
                               ready{_ready_for_append}](
          const nuraft::cb_func::Type type, nuraft::cb_func::Param* event)
        {
          if (type == nuraft::cb_func::BecomeLeader)
          {
            const std::lock_guard lock{state->mutex};
            state->wakeup.notify_all();
          }
          else if (type == nuraft::cb_func::GotAppendEntryReqFromLeader && !ready())
          {
            // NuRaft keeps the election timer alive and asks the leader to
            // back off without rewinding the log. Committed entries still apply.
            return nuraft::cb_func::ReturnCode::ReturnNull;
          }
          else if (type == nuraft::cb_func::SaveSnapshot)
          {
            const auto& request{*static_cast<const nuraft::snapshot_sync_req*>(event->ctx)};
            const auto& snapshot{request.get_snapshot()};
            if (!snapshot.get_last_config() || (request.get_offset() == 0 && !ready())
                || !state_machine->begin_snapshot_object(snapshot, request.get_offset()))
            {
              return nuraft::cb_func::ReturnCode::ReturnNull;
            }
            if (request.is_done())
            {
              state_mgr->check_config(*snapshot.get_last_config());
              log_store->expect_snapshot(snapshot.get_last_log_idx(), snapshot.get_last_log_term());
            }
          }
          return nuraft::cb_func::ReturnCode::Ok;
        };

        nuraft::ptr<nuraft::state_mgr> state_mgr{_state_manager};
        nuraft::ptr<nuraft::state_machine> machine{state_machine};
        nuraft::ptr<nuraft::rpc_listener> listener{_listener};
        nuraft::ptr<nuraft::logger> logger{_logger};
        nuraft::ptr<nuraft::rpc_client_factory> client_factory{_asio_service};
        nuraft::ptr<nuraft::delayed_task_scheduler> scheduler{_asio_service};
        // The NuRaft server takes ownership of the context.
        _server = std::unique_ptr<nuraft::raft_server>{new nuraft::raft_server{
          new nuraft::context{state_mgr, machine, listener, logger, client_factory, scheduler, params}, init
        }};
        if (_listener)
        {
          _snapshot_worker = std::jthread{[this, state_machine](const std::stop_token stop)
          {
            state_machine->serve_snapshot_requests(stop, [this]
            {
              if (_server->is_leader())
              {
                nuraft::raft_server::create_snapshot_options refresh;
                refresh.serialize_commit_ = true;
                _server->create_snapshot(refresh);
              }
            });
          }};
          _listener->listen(_server);
        }
        _worker = std::thread{[this] { run(); }};
      }
      catch (...)
      {
        shutdown_nuraft();
        throw;
      }
    }

    ~Impl() noexcept
    {
      stop();
    }

    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;

    bool submit(std::vector<std::uint8_t> command, Completion completion)
    {
      auto request{std::make_shared<Request>()};
      request->expires_at = Clock::now() + std::chrono::milliseconds{kClientRequestTimeoutMs};
      request->command = std::move(command);
      request->completion = std::move(completion);

      {
        const std::lock_guard lock{_state->mutex};
        if (_state->stopping || _state->pending_commands >= kMaxPendingCommands
            || request->command.size() > kMaxPendingBytes - _state->pending_bytes)
        {
          return false;
        }
        _state->queue.push_back(request);
        request->state = _state;
        ++_state->pending_commands;
        _state->pending_bytes += request->command.size();
      }
      _state->wakeup.notify_one();
      return true;
    }

    std::uint64_t apply_lag() const noexcept
    {
      // Sample on the application I/O thread, which also owns shutdown.
      const auto committed{std::max(_server->get_leader_committed_log_idx(), _server->get_target_committed_log_idx())};
      const auto applied{_machine->last_commit_index()};
      return committed > applied ? committed - applied : 0;
    }

    void stop() noexcept
    {
      const std::lock_guard stop_lock{_stop_mutex};
      {
        const std::lock_guard lock{_state->mutex};
        if (_state->stopping)
        {
          return;
        }
        _state->stopping = true;
      }
      _state->wakeup.notify_all();

      if (_worker.joinable())
      {
        _worker.join();
      }
      shutdown_nuraft();
    }

  private:
    void reconcile_checkpoint(nuraft::state_machine& machine, RaftLogStore& store) const
    {
      const auto applied{machine.last_commit_index()};
      const auto checkpoint{machine.last_snapshot()};
      if (checkpoint)
      {
        const auto index{checkpoint->get_last_log_idx()};
        const auto& config{checkpoint->get_last_config()};
        if (index > applied || index < store.start_index() - 1 || !config)
        {
          throw std::runtime_error{"Raft checkpoint does not match the persisted state machine and log"};
        }
        _state_manager->check_config(*config);
        // Complete a crash-interrupted install before NuRaft starts elections.
        store.expect_snapshot(index, checkpoint->get_last_log_term());
        store.compact(index);
        if (config->get_log_idx() > _state_manager->load_config()->get_log_idx())
        {
          _state_manager->save_config(*config);
        }
      }
      else if (store.start_index() > 1)
      {
        throw std::runtime_error{"Raft log was compacted without an available state machine checkpoint"};
      }
      if (applied < store.start_index() - 1 || applied >= store.next_slot())
      {
        throw std::runtime_error{"Raft state machine index is outside the persisted log and checkpoint"};
      }
    }

    struct SharedState;

    struct Request
    {
      bool is_read() const noexcept
      {
        return !command.empty() && command.front() == static_cast<std::uint8_t>(message::MessageType::kGetRequest);
      }

      ~Request() noexcept
      {
        if (!state)
        {
          return;
        }
        {
          const std::lock_guard lock{state->mutex};
          --state->pending_commands;
          state->pending_bytes -= command.size();
          state->reply_bytes -= reply.size();
        }
        state->wakeup.notify_one();
      }

      std::vector<std::uint8_t> command;
      std::vector<std::uint8_t> reply;
      Completion completion;
      std::shared_ptr<SharedState> state;
      Clock::time_point expires_at;
    };

    struct SharedState
    {
      std::mutex mutex;
      std::condition_variable wakeup;
      std::deque<std::shared_ptr<Request>> queue;
      std::size_t pending_commands{0};
      std::size_t pending_bytes{0};
      std::size_t reply_bytes{0};
      bool stopping{false};
    };

    struct ReadBatch
    {
      std::size_t remaining{0};
      std::uint64_t term{0};
      std::uint64_t index{0};
    };

    void run() noexcept
    {
      ReadBatch batch;
      for (;;)
      {
        std::shared_ptr<Request> request;
        bool stopping;
        bool start_batch{false};
        {
          std::unique_lock lock{_state->mutex};
          _state->wakeup.wait(lock, [this]
          {
            // Only this worker produces replies. Keep room for its next
            // maximum-size result without limiting the number of small GETs.
            return _state->stopping || (!_state->queue.empty()
              && _state->reply_bytes <= kMaxReplyBytes - tcp::kDefaultMaxFrameLength);
          });
          if (_state->queue.empty())
          {
            return;
          }
          stopping = _state->stopping;
          request = std::move(_state->queue.front());
          _state->queue.pop_front();
          if (request->is_read() && batch.remaining == 0)
          {
            // Freeze this FIFO prefix BEFORE starting ReadIndex. Keep replies
            // under the existing byte budget and never batch across a write.
            start_batch = true;
            batch = {};
            for (const auto& next : _state->queue)
            {
              if (!next->is_read())
              {
                break;
              }
              ++batch.remaining;
            }
          }
          else if (batch.remaining)
          {
            --batch.remaining;
          }
        }
        if (stopping || Clock::now() >= request->expires_at)
        {
          complete(request);
          continue;
        }
        process(request, start_batch, batch);
      }
    }

    void read(Request& request, const bool start_batch, ReadBatch& batch) const
    {
      if (start_batch)
      {
        batch.term = _server->get_term();
        const auto index{_server->read_index(request.expires_at)};
        if (index && _machine->wait_until_applied(index, request.expires_at))
        {
          batch.index = index;
        }
      }
      if (!batch.index || !_server->is_leader() || _server->get_term() != batch.term
          || Clock::now() >= request.expires_at)
      {
        return;
      }
      const auto decoded{tcp::decode_message(request.command)};
      const auto& get{dynamic_cast<const message::GetRequest&>(*decoded)};
      auto state{_machine->reader().read_state(get.application_name(), get.key())};
      // Validate the actual SQLite read snapshot, including after database replacement.
      if (static_cast<std::uint64_t>(state.revision().observed()) >= batch.index)
      {
        request.reply = tcp::encode_body(message::GetResponse{get.uuid(), std::move(state)});
      }
    }

    void process(const std::shared_ptr<Request>& request, const bool start_batch, ReadBatch& batch) const noexcept
    {
      if (_standalone)
      {
        // Allow the first single-node election to finish without closing the
        // client connection and dropping subscriptions on that connection.
        std::unique_lock lock{_state->mutex};
        _state->wakeup.wait_until(lock, request->expires_at, [this]
        {
          return _state->stopping || _server->is_leader();
        });
      }
      try
      {
        if (!_server->is_leader())
        {
          const auto term{_server->get_term()};
          const auto leader{_server->get_leader()};
          if (leader > 0 && leader != _server->get_id() && term && term == _server->get_term())
          {
            // The application session already validated this frame. Read only
            // its header so redirecting a large PUT never copies the value.
            tcp::BufferReader header{request->command};
            header.read_u8();
            const auto id{Uuid::from_bytes(header.read_fixed<16>())};
            request->reply = tcp::encode_body(message::NotLeaderResponse{id,
              static_cast<std::uint32_t>(leader), term});
          }
          complete(request);
          return;
        }
        if (request->is_read())
        {
          read(*request, start_batch, batch);
          complete(request);
          return;
        }
        // A blocking append can time out while its entry is still awaiting
        // quorum. In a two-member group NuRaft may keep this leader forever.
        // Let replication catch up before the sole worker adds another entry.
        if (!_ready_for_append()
            || (!_standalone && _server->get_last_log_idx() > _server->get_target_committed_log_idx()))
        {
          complete(request);
          return;
        }
        // Stamp after the leader check and queue wait. Every replica, including
        // one replaying the log much later, must use this same admission time.
        const auto now{std::chrono::system_clock::now().time_since_epoch()};
        tcp::BufferWriter header;
        header.reserve(sizeof(std::int64_t));
        header.write_i64(std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
        auto command_buffer{nuraft::buffer::alloc(header.size() + request->command.size())};
        command_buffer->put_raw(header.bytes().data(), header.size());
        if (!request->command.empty())
        {
          command_buffer->put_raw(request->command.data(), request->command.size());
        }
        command_buffer->pos(0);
        const std::vector<nuraft::ptr<nuraft::buffer>> logs{command_buffer};
        auto result{_server->append_entries(logs)};
        if (result && result->get_accepted() && result->get_result_code() == nuraft::cmd_result_code::OK)
        {
          auto output{result->get()};
          if (output && output->size() && output->size() <= tcp::kDefaultMaxFrameLength)
          {
            const auto* first{output->data_begin()};
            request->reply.assign(first, first + output->size());
          }
        }
      }
      catch (const std::exception& error)
      {
        std::cerr << "Raft submit failed: " << error.what() << '\n';
      }
      catch (...)
      {
      }
      complete(request);
    }

    void complete(const std::shared_ptr<Request>& request) const noexcept
    {
      {
        const std::lock_guard lock{_state->mutex};
        _state->reply_bytes += request->reply.size();
      }
      auto callback{std::move(request->completion)};
      if (!callback)
      {
        return;
      }
      try
      {
        // The alias transfers the request's accounting lifetime through
        // asio::post, even when shutdown cancels the queued callback.
        callback(Response{request, request->reply.empty() ? nullptr : &request->reply});
      }
      catch (const std::exception& error)
      {
        std::cerr << "Raft completion callback failed: " << error.what() << '\n';
      }
      catch (...)
      {
      }
    }

    void shutdown_nuraft() noexcept
    {
      if (_snapshot_worker.joinable())
      {
        _snapshot_worker.request_stop();
        _snapshot_worker.join();
      }
      if (_listener)
      {
        close_nuraft_part([this] { _listener->stop(); });
      }
      if (_server)
      {
        close_nuraft_part([this] { _server->shutdown(); });
      }
      if (_listener)
      {
        close_nuraft_part([this] { _listener->shutdown(); });
      }
      if (_asio_service)
      {
        close_nuraft_part([this] { _asio_service->stop(); });
      }
      // Both workers have joined. No other thread accesses these handles.
      _server.reset();
      _listener.reset();
      _asio_service.reset();
      _logger.reset();
      _state_manager.reset();
    }

    std::shared_ptr<SharedState> _state;
    const bool _standalone;
    const std::shared_ptr<ConfigurationMachine> _machine;
    std::function<bool()> _ready_for_append;
    std::shared_ptr<RaftStateManager> _state_manager;
    nuraft::ptr<nuraft::logger> _logger;
    nuraft::ptr<nuraft::asio_service> _asio_service;
    nuraft::ptr<nuraft::rpc_listener> _listener;
    nuraft::ptr<nuraft::raft_server> _server;
    std::jthread _snapshot_worker;
    std::thread _worker;
    std::mutex _stop_mutex;
  };

  RaftNode::RaftNode(const RaftOptions& options, std::shared_ptr<ConfigurationMachine> state_machine)
    : _impl{std::make_unique<Impl>(options, std::move(state_machine))}
  {
  }

  RaftNode::~RaftNode() noexcept = default;

  bool RaftNode::submit(std::vector<std::uint8_t> command, Completion completion)
  {
    return _impl->submit(std::move(command), std::move(completion));
  }

  std::uint64_t RaftNode::apply_lag() const noexcept
  {
    return _impl->apply_lag();
  }

  void RaftNode::stop() noexcept
  {
    _impl->stop();
  }
}
