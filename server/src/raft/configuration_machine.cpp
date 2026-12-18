#include "raft/configuration_machine.hpp"

#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

#include <algorithm>
#include <array>
#include <iostream>
#include <limits>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"
#include "protocol/configuration/delete_request.hpp"
#include "protocol/configuration/delete_response.hpp"
#include "protocol/configuration/put_request.hpp"
#include "protocol/configuration/put_response.hpp"
#include "protocol/frame_codec.hpp"
#include "protocol/message.hpp"
#include "protocol/message_decoder.hpp"
#include "raft/sha256.hpp"
#include "raft/snapshot_exporter.hpp"
#include "storage/sqlite_storage.hpp"

namespace cipple::raft
{
  namespace
  {
    // Allow more time than NuRaft's 2.5 s default sender context timeout.
    constexpr auto kReceiveIdleTimeout{std::chrono::seconds{5}};
    constexpr std::uint64_t kCheckpointBytes{32u << 20};
    constexpr std::size_t kSnapshotChunkSize{256u << 10};
    constexpr std::size_t kMaximumSnapshotMetadata{1u << 20};
    constexpr std::array<std::uint8_t, 8> kSnapshotMagic{'C', 'I', 'P', 'P', 'S', 'N', 'P', '1'};
    constexpr std::uint32_t kSnapshotFormatVersion{2};

    using storage::SqliteStorage;

    std::filesystem::path append_suffix(std::filesystem::path path, const std::string& suffix)
    {
      path += suffix;
      return path;
    }

    std::filesystem::path pending_snapshot_path(const std::filesystem::path& database)
    {
      return append_suffix(database, ".snapshot.pending");
    }

    std::filesystem::path pending_snapshot_done_path(const std::filesystem::path& database)
    {
      return append_suffix(database, ".snapshot.pending.done");
    }

    class FileHandle
    {
    public:
      FileHandle(const std::filesystem::path& path, const bool write)
      {
        const auto access{write ? GENERIC_WRITE : GENERIC_READ};
        const auto creation{write ? CREATE_ALWAYS : OPEN_EXISTING};
        const DWORD share{write ? 0u : FILE_SHARE_READ | FILE_SHARE_DELETE};
        _handle = CreateFileW(path.c_str(), access, share, nullptr, creation, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (_handle == INVALID_HANDLE_VALUE)
        {
          throw std::system_error{static_cast<int>(GetLastError()), std::system_category(),
                                  write ? "create snapshot file" : "open snapshot file"};
        }
      }

      ~FileHandle() noexcept
      {
        if (_handle != INVALID_HANDLE_VALUE)
        {
          CloseHandle(_handle);
        }
      }

      FileHandle(const FileHandle&) = delete;
      FileHandle& operator=(const FileHandle&) = delete;

      void write_at(const std::uint64_t offset, const std::span<const std::uint8_t> bytes) const
      {
        seek(offset);
        std::size_t written{0};
        while (written < bytes.size())
        {
          const auto chunk{static_cast<DWORD>(std::min<std::size_t>(bytes.size() - written, 1u << 30))};
          DWORD done{0};
          if (!WriteFile(_handle, bytes.data() + written, chunk, &done, nullptr) || done != chunk)
          {
            throw std::system_error{static_cast<int>(GetLastError()), std::system_category(), "write snapshot file"};
          }
          written += done;
        }
      }

      void read_at(const std::uint64_t offset, const std::span<std::uint8_t> bytes) const
      {
        seek(offset);
        DWORD count{0};
        if (!ReadFile(_handle, bytes.data(), static_cast<DWORD>(bytes.size()), &count, nullptr) || count != bytes.size())
        {
          throw std::runtime_error{"could not read a complete snapshot chunk"};
        }
      }

      void flush() const
      {
        if (!FlushFileBuffers(_handle))
        {
          throw std::system_error{static_cast<int>(GetLastError()), std::system_category(), "flush snapshot file"};
        }
      }

      void close() noexcept
      {
        if (_handle != INVALID_HANDLE_VALUE)
        {
          CloseHandle(_handle);
          _handle = INVALID_HANDLE_VALUE;
        }
      }

    private:
      void seek(const std::uint64_t offset) const
      {
        LARGE_INTEGER position{};
        position.QuadPart = static_cast<LONGLONG>(offset);
        if (!SetFilePointerEx(_handle, position, nullptr, FILE_BEGIN))
        {
          throw std::system_error{static_cast<int>(GetLastError()), std::system_category(), "seek snapshot file"};
        }
      }

      HANDLE _handle{INVALID_HANDLE_VALUE};
    };

    struct OutgoingSnapshot
    {
      OutgoingSnapshot(std::shared_ptr<const SnapshotExporter::Image> source, nuraft::ptr<nuraft::snapshot> boundary)
        : image{std::move(source)}, checkpoint{std::move(boundary)}, file{image->path, false}
      {
      }

      std::shared_ptr<const SnapshotExporter::Image> image;
      nuraft::ptr<nuraft::snapshot> checkpoint;
      FileHandle file;
    };

    void rename_replace(const std::filesystem::path& from, const std::filesystem::path& to)
    {
      if (!MoveFileExW(from.c_str(), to.c_str(), MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH))
      {
        throw std::system_error{static_cast<int>(GetLastError()), std::system_category(), "publish snapshot file"};
      }
    }

    void write_file_durable(const std::filesystem::path& path, const std::vector<std::uint8_t>& bytes)
    {
      const auto temporary{append_suffix(path, ".tmp")};
      FileHandle file{temporary, true};
      file.write_at(0, bytes);
      file.flush();
      file.close();
      rename_replace(temporary, path);
    }

    void remove_pending_files(const std::filesystem::path& database)
    {
      // A visible marker must always have a corresponding complete image.
      std::filesystem::remove(pending_snapshot_done_path(database));
      std::filesystem::remove(pending_snapshot_path(database));
    }

    std::vector<std::uint8_t> read_marker(const std::filesystem::path& path)
    {
      const auto size{std::filesystem::file_size(path)};
      constexpr auto overhead{kSnapshotMagic.size() + 4 + 8 + 8 + 32};
      if (size <= overhead || size > kMaximumSnapshotMetadata + overhead)
      {
        throw std::runtime_error{"invalid pending snapshot marker size"};
      }
      std::vector<std::uint8_t> bytes(static_cast<std::size_t>(size));
      FileHandle{path, false}.read_at(0, bytes);
      return bytes;
    }

    struct SnapshotHeader
    {
      std::uint64_t file_size{0};
      std::array<std::uint8_t, 32> sha256{};
      std::vector<std::uint8_t> metadata;
    };

    std::vector<std::uint8_t> encode_snapshot_header(const SnapshotHeader& header)
    {
      tcp::BufferWriter writer;
      writer.reserve(8 + 4 + 8 + header.metadata.size() + 8 + 32);
      writer.write_bytes(kSnapshotMagic);
      writer.write_u32(kSnapshotFormatVersion);
      writer.write_u64(header.metadata.size());
      writer.write_bytes(header.metadata);
      writer.write_u64(header.file_size);
      writer.write_bytes(header.sha256);
      return writer.take_bytes();
    }

    SnapshotHeader decode_snapshot_header(const std::span<const std::uint8_t> bytes)
    {
      tcp::BufferReader reader{bytes};
      const auto magic{reader.read_fixed<8>()};
      if (!std::equal(magic.begin(), magic.end(), kSnapshotMagic.begin()) ||
        reader.read_u32() != kSnapshotFormatVersion)
      {
        throw std::invalid_argument{"unsupported configuration snapshot header"};
      }
      const auto metadata_size{reader.read_u64()};
      if (metadata_size == 0 || metadata_size > kMaximumSnapshotMetadata || metadata_size > reader.remaining())
      {
        throw std::invalid_argument{"invalid configuration snapshot metadata size"};
      }
      SnapshotHeader header;
      const auto metadata{reader.read_bytes(static_cast<std::size_t>(metadata_size))};
      header.metadata.assign(metadata.begin(), metadata.end());
      header.file_size = reader.read_u64();
      const auto digest{reader.read_fixed<32>()};
      std::copy(digest.begin(), digest.end(), header.sha256.begin());
      if (reader.remaining() != 0 || header.file_size == 0)
      {
        throw std::invalid_argument{"malformed configuration snapshot header"};
      }
      return header;
    }

    std::vector<std::uint8_t> serialize_snapshot_metadata(nuraft::snapshot& snapshot)
    {
      const auto encoded{snapshot.serialize()};
      const auto* first{encoded->data_begin()};
      return {first, first + encoded->size()};
    }

    nuraft::ptr<nuraft::snapshot> deserialize_snapshot_metadata(const std::vector<std::uint8_t>& metadata)
    {
      if (metadata.empty() || metadata.size() > kMaximumSnapshotMetadata)
      {
        throw std::invalid_argument{"invalid Raft checkpoint metadata size"};
      }
      auto encoded{nuraft::buffer::alloc(metadata.size())};
      encoded->put_raw(metadata.data(), metadata.size());
      encoded->pos(0);
      auto snapshot{nuraft::snapshot::deserialize(*encoded)};
      if (!snapshot || snapshot->get_type() != nuraft::snapshot::logical_object)
      {
        throw std::invalid_argument{"Raft snapshot metadata is not a logical snapshot"};
      }
      return snapshot;
    }

    SqliteStorage::RaftCheckpoint checkpoint_for(nuraft::snapshot& snapshot)
    {
      if (!snapshot.get_last_config() || snapshot.get_type() != nuraft::snapshot::logical_object)
      {
        throw std::invalid_argument{"invalid Raft checkpoint type or membership"};
      }
      return {snapshot.get_last_log_idx(), snapshot.get_last_log_term(), serialize_snapshot_metadata(snapshot)};
    }

    std::int64_t checked_log_index(const nuraft::ulong index)
    {
      if (index == 0 || index > static_cast<nuraft::ulong>(std::numeric_limits<std::int64_t>::max()))
      {
        throw std::overflow_error{"Raft log index cannot be represented in SQLite"};
      }
      return static_cast<std::int64_t>(index);
    }

    nuraft::ptr<nuraft::buffer> nuraft_buffer(const std::vector<std::uint8_t>& bytes)
    {
      auto result{nuraft::buffer::alloc(bytes.size())};
      if (!bytes.empty())
      {
        result->put_raw(bytes.data(), bytes.size());
      }
      result->pos(0);
      return result;
    }
  }

  struct ConfigurationMachine::IncomingSnapshot
  {
    SnapshotHeader header;
    nuraft::ptr<nuraft::snapshot> snapshot;
    std::unique_ptr<FileHandle> output;
    std::uint64_t next_object{1};
    std::chrono::steady_clock::time_point expires_at;
    bool complete{false};
  };

  ConfigurationMachine::ConfigurationMachine(const std::filesystem::path& database, AppliedHandler on_applied,
                                             const storage::ConfigurationLimits limits,
                                             const std::optional<std::int64_t> expected_database_id)
    : _database{database}
      , _on_applied{std::move(on_applied)}
  {
    _writer = std::make_unique<SqliteStorage>(database, limits);
    // Refuse a mixed file pair before a pending install can modify either file.
    if (expected_database_id && *expected_database_id != _writer->database_id())
    {
      throw std::runtime_error{"Application and Raft databases do not belong to the same replica"};
    }
    recover_pending_snapshot();
    load_checkpoint();
    _exporter = std::make_unique<SnapshotExporter>(_database);
    _reader = std::make_unique<SqliteStorage>(database, limits);
    _last_commit_index.store(static_cast<std::uint64_t>(_writer->raft_applied_index()));
  }

  ConfigurationMachine::~ConfigurationMachine() noexcept
  {
    // On orderly shutdown only a completed transfer can be useful on restart.
    expire_partial_snapshot(std::chrono::steady_clock::time_point::max());
  }

  storage::SqliteStorage& ConfigurationMachine::reader() const noexcept
  {
    return *_reader;
  }

  void ConfigurationMachine::configure_checkpoints(const std::int32_t distance, const std::uint64_t applied_bytes)
  {
    if (distance <= 0)
    {
      throw std::invalid_argument{"Raft checkpoint distance must be positive"};
    }
    const std::lock_guard lock{_apply_mutex};
    _checkpoint_distance = static_cast<std::uint64_t>(distance);
    _bytes_since_checkpoint = applied_bytes;
  }

  bool ConfigurationMachine::ready_for_append() const
  {
    return !_failed.load() && _writer->ready_for_append();
  }

  bool ConfigurationMachine::wait_until_applied(const std::uint64_t index,
                                                const std::chrono::steady_clock::time_point deadline) const
  {
    std::unique_lock lock{_apply_mutex};
    return _progress.wait_until(lock, deadline, [this, index]
    {
      return _failed.load() || _last_commit_index.load() >= index;
    }) && !_failed.load();
  }

  void ConfigurationMachine::fail() noexcept
  {
    _failed.store(true);
    _progress.notify_all();
  }

  void ConfigurationMachine::ensure_open() const
  {
    if (_failed.load())
    {
      throw std::runtime_error{"configuration state machine is closed after a persistence failure"};
    }
  }

  void ConfigurationMachine::notify_applied(std::optional<entity::ConfigKey> key) const noexcept
  {
    if (!_on_applied)
    {
      return;
    }
    try
    {
      _on_applied(std::move(key));
    }
    catch (const std::exception& error)
    {
      std::cerr << "Configuration apply notification failed: " << error.what() << '\n';
    }
    catch (...)
    {
    }
  }

  nuraft::ptr<nuraft::buffer> ConfigurationMachine::commit(const nuraft::ulong log_idx, nuraft::buffer& data)
  {
    const std::lock_guard lock{_apply_mutex};
    try
    {
      ensure_open();
      tcp::BufferReader entry{{data.data_begin(), data.size()}};
      const storage::ApplyContext context{checked_log_index(log_idx), entry.read_i64()};
      // Leader timestamps differ between attempts. Only the client bytes
      // identify the original operation for the UUID conflict check.
      const auto command{entry.read_bytes(entry.remaining())};
      auto decoded{tcp::decode_message(command)};

      std::vector<std::uint8_t> response;
      std::optional<entity::ConfigKey> changed;
      const auto apply{[&](const auto& request, const std::optional<std::string_view> value)
      {
        const storage::Mutation mutation{request.uuid(), request.application_name(), request.key(), value,
                                         request.condition()};
        const auto applied{_writer->apply_raft_mutation(mutation, sha256(command), context)};
        if (applied.data_changed)
        {
          changed.emplace(request.application_name(), request.key());
        }
        return applied.result;
      }};
      if (const auto* request{dynamic_cast<const message::PutRequest*>(decoded.get())})
      {
        response = tcp::encode_body(message::PutResponse{request->uuid(), apply(*request, request->value())});
      }
      else if (const auto* request{dynamic_cast<const message::DeleteRequest*>(decoded.get())})
      {
        response = tcp::encode_body(message::DeleteResponse{request->uuid(), apply(*request, std::nullopt)});
      }
      else
      {
        throw std::invalid_argument{"unsupported Raft application command"};
      }

      _bytes_since_checkpoint += data.size();
      _last_commit_index.store(log_idx);
      _progress.notify_all();
      if (changed)
      {
        notify_applied(std::move(changed));
      }
      return nuraft_buffer(response);
    }
    catch (...)
    {
      fail();
      throw;
    }
  }

  nuraft::ptr<nuraft::buffer> ConfigurationMachine::pre_commit(const nuraft::ulong, nuraft::buffer&)
  {
    return nullptr;
  }

  void ConfigurationMachine::rollback(const nuraft::ulong, nuraft::buffer&)
  {
  }

  void ConfigurationMachine::commit_config(const nuraft::ulong log_idx, nuraft::ptr<nuraft::cluster_config>&)
  {
    const std::lock_guard lock{_apply_mutex};
    try
    {
      ensure_open();
      _writer->apply_raft_progress(checked_log_index(log_idx));
      _last_commit_index.store(log_idx);
      _progress.notify_all();
    }
    catch (...)
    {
      fail();
      throw;
    }
  }

  bool ConfigurationMachine::begin_snapshot_object(const nuraft::snapshot& snapshot,
                                                   const nuraft::ulong object) noexcept
  {
    const std::lock_guard lock{_snapshot_mutex};
    if (_failed.load() || (_incoming && _incoming->complete))
    {
      return false;
    }
    if (object == 0)
    {
      return true;
    }
    if (!_incoming || object > _incoming->next_object ||
        _incoming->snapshot->get_last_log_idx() != snapshot.get_last_log_idx() ||
        _incoming->snapshot->get_last_log_term() != snapshot.get_last_log_term())
    {
      return false;
    }
    // NuRaft calls save_logical_snp_obj after the admission callback. Do not
    // expire the preceding chunks between those two calls.
    _incoming->expires_at = std::chrono::steady_clock::time_point::max();
    return true;
  }

  void ConfigurationMachine::expire_partial_snapshot(const std::chrono::steady_clock::time_point now) noexcept
  {
    // The Asio timer should never wait for disk I/O in a Raft callback.
    const std::unique_lock lock{_snapshot_mutex, std::try_to_lock};
    if (!lock || !_incoming || _incoming->complete || now < _incoming->expires_at)
    {
      return;
    }
    try
    {
      discard_incoming();
    }
    catch (const std::exception& error)
    {
      std::cerr << "Removing partial snapshot failed: " << error.what() << '\n';
    }
  }

  void ConfigurationMachine::save_logical_snp_obj(nuraft::snapshot& s, nuraft::ulong& obj_id,
                                                  nuraft::buffer& data, const bool is_first_obj,
                                                  const bool is_last_obj)
  {
    try
    {
      ensure_open();
      const std::span<const std::uint8_t> bytes{data.data_begin(), data.size()};
      const std::lock_guard lock{_snapshot_mutex};
      if (obj_id == 0)
      {
        if (!is_first_obj || is_last_obj)
        {
          throw std::invalid_argument{"invalid snapshot header flags"};
        }
        auto incoming{std::make_unique<IncomingSnapshot>()};
        incoming->header = decode_snapshot_header(bytes);
        if (incoming->header.metadata != checkpoint_for(s).metadata)
        {
          throw std::invalid_argument{"snapshot metadata does not match the Raft envelope"};
        }
        incoming->snapshot = deserialize_snapshot_metadata(incoming->header.metadata);
        discard_incoming();
        incoming->output = std::make_unique<FileHandle>(pending_snapshot_path(_database), true);
        incoming->expires_at = std::chrono::steady_clock::now() + kReceiveIdleTimeout;
        _incoming = std::move(incoming);
        obj_id = 1;
        return;
      }

      if (!_incoming || _incoming->snapshot->get_last_log_idx() != s.get_last_log_idx() ||
          _incoming->snapshot->get_last_log_term() != s.get_last_log_term() || _incoming->complete)
      {
        throw std::invalid_argument{"snapshot chunk has no matching pending transfer"};
      }
      auto& incoming{*_incoming};
      const auto size{incoming.header.file_size};
      const auto chunk_count{1 + (size - 1) / kSnapshotChunkSize};
      if (is_first_obj || obj_id > chunk_count || obj_id > incoming.next_object)
      {
        throw std::invalid_argument{"snapshot chunk object id is out of range"};
      }
      const auto offset{(obj_id - 1) * kSnapshotChunkSize};
      const auto expected{static_cast<std::size_t>(std::min<std::uint64_t>(kSnapshotChunkSize, size - offset))};
      if (bytes.size() != expected || (obj_id == chunk_count) != is_last_obj)
      {
        throw std::invalid_argument{"snapshot chunk does not match its manifest"};
      }
      incoming.output->write_at(offset, bytes);
      incoming.next_object = std::max(incoming.next_object, obj_id + 1);
      if (is_last_obj)
      {
        incoming.output->flush();
        incoming.output.reset();
        if (sha256_file(pending_snapshot_path(_database), size) != incoming.header.sha256)
        {
          throw std::runtime_error{"received snapshot image digest mismatch"};
        }
        // NuRaft compacts before calling apply_snapshot. Persist the recovery
        // marker before acknowledging the last chunk, and remove it only once
        // the application DB and its embedded checkpoint are both durable.
        write_file_durable(pending_snapshot_done_path(_database), encode_snapshot_header(incoming.header));
        incoming.complete = true;
      }
      else
      {
        incoming.expires_at = std::chrono::steady_clock::now() + kReceiveIdleTimeout;
      }
      obj_id = incoming.next_object;
    }
    catch (...)
    {
      fail();
      throw;
    }
  }

  bool ConfigurationMachine::apply_snapshot(nuraft::snapshot& s)
  {
    const std::lock_guard lock{_apply_mutex};
    try
    {
      ensure_open();
      std::unique_ptr<IncomingSnapshot> incoming;
      {
        const std::lock_guard snapshot_lock{_snapshot_mutex};
        if (!_incoming || !_incoming->complete || _incoming->header.metadata != checkpoint_for(s).metadata)
        {
          throw std::runtime_error{"complete pending snapshot is missing at apply time"};
        }
        incoming = std::move(_incoming);
      }
      install_received_snapshot(*incoming);
      remove_pending_files(_database);
      _bytes_since_checkpoint = 0;
      _last_commit_index.store(s.get_last_log_idx());
      _progress.notify_all();
      notify_applied(std::nullopt);
      return true;
    }
    catch (const std::exception& error)
    {
      std::cerr << "Applying configuration snapshot failed: " << error.what() << '\n';
      fail();
      return false;
    }
  }

  void ConfigurationMachine::serve_snapshot_requests(const std::stop_token stop, const std::function<void()>& refresh)
  {
    _exporter->run(stop, [this, &refresh]
    {
      {
        const std::lock_guard lock{_apply_mutex};
        ensure_open();
        const auto checkpoint{last_snapshot()};
        if (checkpoint && checkpoint->get_last_log_idx() == _last_commit_index.load())
        {
          _exporter->pin_if_requested(checked_log_index(checkpoint->get_last_log_idx()));
          return;
        }
      }
      // No historical images exist. NuRaft must select a fresh index, term
      // and membership and retry object zero under that new identity. Calling
      // it inside read_logical_snp_obj would re-enter Raft under a peer lock.
      refresh();
    });
  }

  int ConfigurationMachine::read_logical_snp_obj(nuraft::snapshot& s, void*& user_snp_ctx, const nuraft::ulong obj_id,
                                                 nuraft::ptr<nuraft::buffer>& data_out, bool& is_last_obj)
  {
    try
    {
      ensure_open();
      data_out = nullptr;
      is_last_obj = false;
      if (!user_snp_ctx)
      {
        const std::lock_guard lock{_snapshot_mutex};
        if (obj_id != 0 || !_checkpoint || checkpoint_for(*_checkpoint) != checkpoint_for(s))
        {
          return -1;
        }
        auto image{_exporter->acquire(s.get_last_log_idx())};
        if (!image)
        {
          // NuRaft resets this peer's context and tries again on a heartbeat.
          return -1;
        }
        auto outgoing{std::make_unique<OutgoingSnapshot>(std::move(image), _checkpoint)};
        user_snp_ctx = outgoing.release();
      }
      const auto& outgoing{*static_cast<const OutgoingSnapshot*>(user_snp_ctx)};
      const auto& image{*outgoing.image};
      if (s.get_last_log_idx() != image.index || s.get_last_log_term() != outgoing.checkpoint->get_last_log_term())
      {
        return -1;
      }
      if (obj_id == 0)
      {
        const SnapshotHeader header{image.size, image.sha256, serialize_snapshot_metadata(*outgoing.checkpoint)};
        data_out = nuraft_buffer(encode_snapshot_header(header));
        return 0;
      }
      const auto chunk_count{1 + (image.size - 1) / kSnapshotChunkSize};
      if (obj_id > chunk_count)
      {
        return -1;
      }
      const auto offset{(obj_id - 1) * kSnapshotChunkSize};
      const auto amount{static_cast<std::size_t>(std::min<std::uint64_t>(kSnapshotChunkSize, image.size - offset))};
      data_out = nuraft::buffer::alloc(amount);
      outgoing.file.read_at(offset, {data_out->data_begin(), amount});
      is_last_obj = obj_id == chunk_count;
      return 0;
    }
    catch (const std::exception& error)
    {
      std::cerr << "Reading snapshot failed: " << error.what() << '\n';
      data_out = nullptr;
      return -1;
    }
  }

  void ConfigurationMachine::free_user_snp_ctx(void*& user_snp_ctx)
  {
    const std::lock_guard lock{_snapshot_mutex};
    const std::unique_ptr<OutgoingSnapshot> outgoing{static_cast<OutgoingSnapshot*>(std::exchange(user_snp_ctx, nullptr))};
  }

  nuraft::ptr<nuraft::snapshot> ConfigurationMachine::last_snapshot()
  {
    const std::lock_guard lock{_snapshot_mutex};
    return _checkpoint;
  }

  nuraft::ulong ConfigurationMachine::last_commit_index()
  {
    return _last_commit_index.load();
  }

  void ConfigurationMachine::create_snapshot(nuraft::snapshot& s,
                                             nuraft::async_result<bool>::handler_type& when_done)
  {
    bool succeeded{false};
    nuraft::ptr<std::exception> error;
    try
    {
      const std::lock_guard lock{_apply_mutex};
      ensure_open();
      const auto index{s.get_last_log_idx()};
      if (index != 0 && index == _last_commit_index.load())
      {
        const auto info{checkpoint_for(s)};
        auto checkpoint{deserialize_snapshot_metadata(info.metadata)};
        // The durable state machine already contains this prefix. The metadata
        // alone authorizes prefix compaction, even if no peer needs a copy.
        _writer->record_raft_checkpoint(info);
        _bytes_since_checkpoint = 0;
        {
          const std::lock_guard snapshot_lock{_snapshot_mutex};
          _checkpoint = std::move(checkpoint);
        }
        _exporter->pin_if_requested(checked_log_index(index));
        succeeded = true;
      }
    }
    catch (const std::exception& failure)
    {
      fail();
      error = nuraft::cs_new<std::runtime_error>(failure.what());
    }
    when_done(succeeded, error);
  }

  bool ConfigurationMachine::chk_create_snapshot()
  {
    const std::lock_guard lock{_apply_mutex};
    const auto applied{_last_commit_index.load()};
    const auto checkpoint{last_snapshot()};
    const auto prefix{checkpoint ? checkpoint->get_last_log_idx() : 0};
    const bool large{_bytes_since_checkpoint >= kCheckpointBytes};
    return !_failed.load() && applied > prefix && (large || applied - prefix >= _checkpoint_distance)
      && _exporter->can_checkpoint(applied, large);
  }

  bool ConfigurationMachine::allow_leadership_transfer()
  {
    return !_failed.load();
  }

  void ConfigurationMachine::discard_incoming()
  {
    _incoming.reset();
    remove_pending_files(_database);
  }

  void ConfigurationMachine::install_received_snapshot(const IncomingSnapshot& incoming)
  {
    const auto checkpoint{checkpoint_for(*incoming.snapshot)};
    const auto applied{static_cast<std::uint64_t>(_writer->raft_applied_index())};
    if (applied < checkpoint.log_index)
    {
      _writer->restore_raft_snapshot(pending_snapshot_path(_database), checkpoint);
    }
    else if (applied == checkpoint.log_index)
    {
      // Restart after the atomic SQLite restore but before retiring the marker.
      _writer->record_raft_checkpoint(checkpoint);
    }
    else
    {
      throw std::runtime_error{"cannot install a snapshot older than the applied state"};
    }
    const std::lock_guard lock{_snapshot_mutex};
    _checkpoint = incoming.snapshot;
  }

  void ConfigurationMachine::recover_pending_snapshot()
  {
    const auto done{pending_snapshot_done_path(_database)};
    const auto image{pending_snapshot_path(_database)};
    std::filesystem::remove(append_suffix(done, ".tmp"));
    if (!std::filesystem::exists(done))
    {
      std::filesystem::remove(image);
      return;
    }
    IncomingSnapshot pending;
    pending.header = decode_snapshot_header(read_marker(done));
    pending.snapshot = deserialize_snapshot_metadata(pending.header.metadata);
    if (sha256_file(image, pending.header.file_size) != pending.header.sha256)
    {
      throw std::runtime_error{"complete pending Raft snapshot is corrupt; refusing to open state machine"};
    }
    if (static_cast<std::uint64_t>(_writer->raft_applied_index()) <= pending.snapshot->get_last_log_idx())
    {
      install_received_snapshot(pending);
    }
    remove_pending_files(_database);
  }

  void ConfigurationMachine::load_checkpoint()
  {
    const auto info{_writer->raft_checkpoint()};
    if (!info)
    {
      return;
    }
    auto checkpoint{deserialize_snapshot_metadata(info->metadata)};
    if (checkpoint_for(*checkpoint) != *info)
    {
      throw std::runtime_error{"Raft checkpoint does not match the persisted state machine"};
    }
    _checkpoint = std::move(checkpoint);
  }
}
