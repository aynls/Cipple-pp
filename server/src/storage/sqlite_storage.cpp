#include "sqlite_storage.hpp"

#include <sqlite3.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <utility>

#include "protocol/frame_codec.hpp"

namespace cipple::storage
{
  namespace
  {
    using entity::WriteResult;
    using entity::WriteStatus;

    constexpr std::size_t kSha256Length{32};
    constexpr std::int64_t kExpiryBatchSize{64};

    constexpr char kSchema[]{
      R"sql(
      CREATE TABLE configuration (
        application_name BLOB NOT NULL,
        key BLOB NOT NULL,
        value BLOB NOT NULL CHECK (typeof(value) = 'blob'),
        modification_revision INTEGER NOT NULL CHECK (modification_revision > 0),
        PRIMARY KEY (application_name, key)
      ) WITHOUT ROWID;

      CREATE TABLE request_result (
        uuid BLOB PRIMARY KEY CHECK (typeof(uuid) = 'blob' AND length(uuid) = 16),
        command_hash BLOB NOT NULL CHECK (typeof(command_hash) = 'blob' AND length(command_hash) = 32),
        status INTEGER NOT NULL CHECK (status IN (0, 1, 2, 6)),
        log_index INTEGER NOT NULL CHECK (log_index > 0)
      ) WITHOUT ROWID;

      CREATE TABLE raft_state (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        applied_index INTEGER NOT NULL,
        applied_time_ms INTEGER NOT NULL DEFAULT 0 CHECK (applied_time_ms >= 0),
        max_configurations INTEGER NOT NULL CHECK (max_configurations > 0),
        max_configuration_bytes INTEGER NOT NULL CHECK (max_configuration_bytes > 0),
        configuration_count INTEGER NOT NULL DEFAULT 0 CHECK (configuration_count BETWEEN 0 AND max_configurations),
        configuration_bytes INTEGER NOT NULL DEFAULT 0 CHECK (configuration_bytes BETWEEN 0 AND max_configuration_bytes),
        snapshot_log_index INTEGER NOT NULL,
        snapshot_log_term INTEGER NOT NULL,
        snapshot_metadata BLOB,
        CHECK (snapshot_log_index BETWEEN 0 AND applied_index),
        CHECK (
          (snapshot_log_index = 0 AND snapshot_log_term = 0 AND snapshot_metadata IS NULL)
          OR (snapshot_log_index > 0 AND snapshot_log_term > 0
            AND typeof(snapshot_metadata) = 'blob' AND length(snapshot_metadata) > 0)
        )
      ) WITHOUT ROWID;
    )sql"
    };

    [[noreturn]] void throw_sqlite(sqlite3* db, const int error, const char* operation)
    {
      const auto* detail{db ? sqlite3_errmsg(db) : sqlite3_errstr(error)};
      throw std::runtime_error{std::string{"SQLite "} + operation + " (" + std::to_string(error) + "): " + detail};
    }

    void check(sqlite3* db, const int result, const char* operation)
    {
      if (result != SQLITE_OK)
      {
        throw_sqlite(db, result, operation);
      }
    }

    void execute_sql(sqlite3* db, const char* sql, const char* operation)
    {
      check(db, sqlite3_exec(db, sql, nullptr, nullptr, nullptr), operation);
    }

    class Statement
    {
    public:
      Statement(sqlite3* db, const char* sql)
      {
        check(db, sqlite3_prepare_v2(db, sql, -1, &_stmt, nullptr), "prepare statement");
      }

      ~Statement() noexcept
      {
        sqlite3_finalize(_stmt);
      }

      Statement(const Statement&) = delete;
      Statement& operator=(const Statement&) = delete;

      void bind(const int index, const std::int64_t value) const
      {
        check(db(), sqlite3_bind_int64(_stmt, index, value), "bind integer");
      }

      void bind(const int index, const Uuid& uuid) const
      {
        const auto& bytes{uuid.bytes()};
        bind_bytes(index, {reinterpret_cast<const char*>(bytes.data()), bytes.size()});
      }

      void bind_bytes(const int index, const std::string_view value) const
      {
        const auto* data{value.empty() ? "" : value.data()};
        check(db(), sqlite3_bind_blob64(_stmt, index, data, value.size(), SQLITE_TRANSIENT), "bind bytes");
      }

      bool next() const
      {
        const auto result{sqlite3_step(_stmt)};
        if (result == SQLITE_ROW)
        {
          return true;
        }
        if (result != SQLITE_DONE)
        {
          throw_sqlite(db(), result, "step statement");
        }
        return false;
      }

      void execute() const
      {
        if (next())
        {
          throw std::runtime_error{"SQLite write unexpectedly returned a row"};
        }
      }

      bool is_null(const int column) const noexcept
      {
        return sqlite3_column_type(_stmt, column) == SQLITE_NULL;
      }

      std::int64_t integer(const int column) const noexcept
      {
        return sqlite3_column_int64(_stmt, column);
      }

      std::string_view bytes(const int column) const
      {
        const auto* data{static_cast<const char*>(sqlite3_column_blob(_stmt, column))};
        if (data == nullptr)
        {
          if (sqlite3_errcode(db()) == SQLITE_NOMEM)
          {
            throw_sqlite(db(), SQLITE_NOMEM, "read column");
          }
          return {};
        }
        return {data, static_cast<std::size_t>(sqlite3_column_bytes(_stmt, column))};
      }

    private:
      sqlite3* db() const noexcept
      {
        return sqlite3_db_handle(_stmt);
      }

      sqlite3_stmt* _stmt{nullptr};
    };

    class Transaction
    {
    public:
      explicit Transaction(sqlite3* db) : _db{db}
      {
        execute_sql(_db, "BEGIN IMMEDIATE", "begin transaction");
      }

      ~Transaction() noexcept
      {
        if (!sqlite3_get_autocommit(_db))
        {
          sqlite3_exec(_db, "ROLLBACK", nullptr, nullptr, nullptr);
        }
      }

      Transaction(const Transaction&) = delete;
      Transaction& operator=(const Transaction&) = delete;

      void commit() const
      {
        execute_sql(_db, "COMMIT", "commit transaction");
      }

    private:
      sqlite3* _db;
    };

    void bind_key(const Statement& statement, const std::string_view application_name, const std::string_view key)
    {
      // Compare keys byte for byte, including embedded zero bytes.
      statement.bind_bytes(1, application_name);
      statement.bind_bytes(2, key);
    }

    bool is_empty_database(sqlite3* db)
    {
      return !Statement{db, "SELECT 1 FROM sqlite_master LIMIT 1"}.next();
    }

    void check_schema(sqlite3* db, const ConfigurationLimits limits)
    {
      execute_sql(db, R"sql(
        SELECT application_name, key, value, modification_revision FROM configuration LIMIT 0;
        SELECT uuid, command_hash, status, log_index FROM request_result LIMIT 0;
        SELECT id, applied_index, applied_time_ms,
               snapshot_log_index, snapshot_log_term, snapshot_metadata
          FROM raft_state LIMIT 0;
      )sql", "check storage schema");
      const Statement usage{db, R"sql(
        SELECT max_configurations, max_configuration_bytes, configuration_count, configuration_bytes,
               (SELECT COUNT(*) FROM configuration),
               (SELECT COALESCE(SUM(length(application_name) + length(key) + length(value)), 0) FROM configuration)
          FROM raft_state WHERE id = 1
      )sql"};
      if (!usage.next() || ConfigurationLimits{usage.integer(0), usage.integer(1)} != limits)
      {
        throw std::runtime_error{"Configuration limits differ from the persisted shard limits"};
      }
      if (usage.integer(2) != usage.integer(4) || usage.integer(3) != usage.integer(5))
      {
        throw std::runtime_error{"Stored configuration usage disagrees with the current rows"};
      }
    }

    struct RaftStateRow
    {
      std::int64_t applied_index{0};
      SqliteStorage::RaftCheckpoint checkpoint;
    };

    std::array<std::uint8_t, kSha256Length> copy_sha256(const std::string_view bytes, const char* what)
    {
      if (bytes.size() != kSha256Length)
      {
        throw std::runtime_error{std::string{"Invalid SHA-256 length in "} + what};
      }
      std::array<std::uint8_t, kSha256Length> result{};
      std::memcpy(result.data(), bytes.data(), bytes.size());
      return result;
    }

    RaftStateRow read_raft_state(sqlite3* db)
    {
      const Statement query{
        db, R"sql(
        SELECT applied_index,
               snapshot_log_index, snapshot_log_term, snapshot_metadata
        FROM raft_state WHERE id = 1
      )sql"
      };
      if (!query.next())
      {
        throw std::runtime_error{"Raft storage state row is missing"};
      }
      RaftStateRow state{
        .applied_index = query.integer(0),
      };
      if (state.applied_index < 0)
      {
        throw std::runtime_error{"Raft storage state contains a negative counter"};
      }
      const auto snapshot_index{query.integer(1)};
      const auto snapshot_term{query.integer(2)};
      if (snapshot_index < 0 || snapshot_index > state.applied_index || snapshot_term < 0)
      {
        throw std::runtime_error{"Raft checkpoint is outside the applied prefix"};
      }
      if (snapshot_index != 0)
      {
        const auto metadata{query.bytes(3)};
        if (snapshot_term == 0 || metadata.empty())
        {
          throw std::runtime_error{"Raft checkpoint is incomplete"};
        }
        state.checkpoint.log_index = static_cast<std::uint64_t>(snapshot_index);
        state.checkpoint.log_term = static_cast<std::uint64_t>(snapshot_term);
        state.checkpoint.metadata.assign(metadata.begin(), metadata.end());
      }
      return state;
    }

    void insert_initial_raft_state(sqlite3* db, const ConfigurationLimits limits)
    {
      const Statement insert{
        db, R"sql(
        INSERT INTO raft_state(id, applied_index, snapshot_log_index, snapshot_log_term,
                               max_configurations, max_configuration_bytes)
        VALUES (1, 0, 0, 0, ?1, ?2)
      )sql"
      };
      insert.bind(1, limits.max_keys);
      insert.bind(2, limits.max_bytes);
      insert.execute();
    }

    entity::ConfigurationState load_state(sqlite3* db, const std::string_view application, const std::string_view key)
    {
      // One SQLite statement gives the value and applied index the same snapshot,
      // including when there is no row for this key.
      const Statement query{
        db, R"sql(
        SELECT r.applied_index, c.modification_revision, c.value
          FROM raft_state AS r
          LEFT JOIN configuration AS c ON c.application_name = ?1 AND c.key = ?2
         WHERE r.id = 1
      )sql"
      };
      bind_key(query, application, key);
      if (!query.next())
      {
        throw std::runtime_error{"Raft storage state row is missing"};
      }
      const auto observed{query.integer(0)};
      if (query.is_null(1))
      {
        return {std::string{application}, std::string{key}, {observed, std::nullopt}, std::nullopt};
      }
      return {std::string{application}, std::string{key}, {observed, query.integer(1)}, std::string{query.bytes(2)}};
    }

    struct ExistingRow
    {
      std::optional<std::int64_t> revision;
      std::int64_t value_bytes{0};
    };

    ExistingRow lookup_row(sqlite3* db, const Mutation& mutation)
    {
      const Statement query{db, R"sql(
        SELECT modification_revision, length(value) FROM configuration WHERE application_name = ?1 AND key = ?2
      )sql"};
      bind_key(query, mutation.application_name, mutation.key);
      if (!query.next())
      {
        return {};
      }
      return {query.integer(0), query.integer(1)};
    }

    bool account_for_change(sqlite3* db, const Mutation& mutation, const ExistingRow& previous)
    {
      // Called after the frame size check. Keys are charged only on creation
      // and refunded only when an existing row is deleted.
      const std::int64_t rows{int(mutation.value.has_value()) - int(previous.revision.has_value())};
      const auto key_bytes{static_cast<std::int64_t>(mutation.application_name.size() + mutation.key.size())};
      const auto value_bytes{static_cast<std::int64_t>(mutation.value.value_or(std::string_view{}).size())};
      const auto bytes{rows * key_bytes + value_bytes - previous.value_bytes};
      if (rows == 0 && bytes == 0)
      {
        return true;
      }
      const Statement update{db, R"sql(
        UPDATE raft_state SET configuration_count = configuration_count + ?1,
                              configuration_bytes = configuration_bytes + ?2
        WHERE id = 1 AND ?1 <= max_configurations - configuration_count
                     AND ?2 <= max_configuration_bytes - configuration_bytes
      )sql"};
      update.bind(1, rows);
      update.bind(2, bytes);
      update.execute();
      return sqlite3_changes(db) == 1;
    }

    bool write_configuration(sqlite3* db, const Mutation& mutation, const std::int64_t log_index)
    {
      if (!mutation.value)
      {
        const Statement erase{db, "DELETE FROM configuration WHERE application_name = ?1 AND key = ?2"};
        bind_key(erase, mutation.application_name, mutation.key);
        erase.execute();
        return sqlite3_changes(db) != 0;
      }
      const Statement put{
        db, R"sql(
        INSERT INTO configuration(application_name, key, value, modification_revision)
        VALUES (?1, ?2, ?3, ?4)
        ON CONFLICT(application_name, key) DO UPDATE SET
          value = excluded.value, modification_revision = excluded.modification_revision
      )sql"
      };
      bind_key(put, mutation.application_name, mutation.key);
      put.bind_bytes(3, *mutation.value);
      put.bind(4, log_index);
      put.execute();
      return true;
    }

    void reclaim_expired_results(sqlite3* db, const std::int64_t now)
    {
      // Only valid UUIDv7 values enter this table. Its BLOB primary key orders
      // their creation times and breaks ties identically on every replica.
      const auto cutoff{Uuid::last_v7_at_or_before(now - entity::kWriteLifetimeMs)};
      if (!cutoff)
      {
        return;
      }
      const Statement prune{
        db, R"sql(
        DELETE FROM request_result WHERE uuid IN (
          SELECT uuid FROM request_result WHERE uuid <= ?1 ORDER BY uuid LIMIT ?2
        )
      )sql"
      };
      prune.bind(1, *cutoff);
      prune.bind(2, kExpiryBatchSize);
      prune.execute();
    }

    struct StoredRequestResult
    {
      std::array<std::uint8_t, kSha256Length> command_hash{};
      WriteResult result;
    };

    std::optional<StoredRequestResult> find_request_result(sqlite3* db, const Uuid& uuid)
    {
      const Statement query{db, "SELECT command_hash, status, log_index FROM request_result WHERE uuid = ?1"};
      query.bind(1, uuid);
      if (!query.next())
      {
        return std::nullopt;
      }
      const auto status{static_cast<WriteStatus>(query.integer(1))};
      const auto revision{status == WriteStatus::kApplied ? std::optional{query.integer(2)} : std::nullopt};
      return StoredRequestResult{copy_sha256(query.bytes(0), "request_result.command_hash"),
                                 WriteResult{status, revision}};
    }

    void insert_request_result(sqlite3* db, const Uuid& uuid, const std::span<const std::uint8_t> command_hash,
                               const WriteStatus status, const std::int64_t log_index)
    {
      const Statement insert{
        db, "INSERT INTO request_result(uuid, command_hash, status, log_index) VALUES (?1, ?2, ?3, ?4)"
      };
      insert.bind(1, uuid);
      insert.bind_bytes(2, {reinterpret_cast<const char*>(command_hash.data()), command_hash.size()});
      insert.bind(3, static_cast<std::int64_t>(status));
      insert.bind(4, log_index);
      insert.execute();
    }

    std::int64_t advance_applied_index(sqlite3* db, const ApplyContext context)
    {
      if (context.leader_time_ms < 0)
      {
        throw std::invalid_argument{"Raft command timestamp cannot be negative"};
      }
      // A leader change or a clock correction must never reopen an expired window.
      const Statement update{
        db, R"sql(
        UPDATE raft_state SET applied_index = ?1, applied_time_ms = MAX(applied_time_ms, ?2)
        WHERE id = 1 AND applied_index < ?1
        RETURNING applied_time_ms
      )sql"
      };
      update.bind(1, context.log_index);
      update.bind(2, context.leader_time_ms);
      if (!update.next())
      {
        throw std::runtime_error{"Raft applied index must advance on the existing state row"};
      }
      const auto now{update.integer(0)};
      update.execute();
      return now;
    }

    void copy_database(sqlite3* source, sqlite3* destination)
    {
      auto* raw{sqlite3_backup_init(destination, "main", source, "main")};
      if (!raw)
      {
        throw_sqlite(destination, sqlite3_errcode(destination), "initialize SQLite backup");
      }
      std::unique_ptr<sqlite3_backup, decltype(&sqlite3_backup_finish)> backup{raw, sqlite3_backup_finish};
      int step{SQLITE_OK};
      std::size_t busy_retries{0};
      while (step == SQLITE_OK || step == SQLITE_BUSY || step == SQLITE_LOCKED)
      {
        step = sqlite3_backup_step(backup.get(), 512);
        if (step == SQLITE_BUSY || step == SQLITE_LOCKED)
        {
          if (++busy_retries > 10'000)
          {
            throw_sqlite(destination, step, "wait for SQLite backup access");
          }
          sqlite3_sleep(1);
        }
      }
      const auto finished{sqlite3_backup_finish(backup.release())};
      if (step != SQLITE_DONE)
      {
        throw_sqlite(destination, step, "copy SQLite database");
      }
      check(destination, finished, "finish SQLite backup");
    }

    void validate_checkpoint(const SqliteStorage::RaftCheckpoint& checkpoint)
    {
      constexpr auto max{static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())};
      if (checkpoint.log_index == 0 || checkpoint.log_index > max || checkpoint.log_term == 0 ||
          checkpoint.log_term > max || checkpoint.metadata.empty())
      {
        throw std::invalid_argument{"invalid Raft checkpoint"};
      }
    }
  }

  bool SqliteStorage::RaftCheckpoint::operator==(const RaftCheckpoint&) const noexcept = default;

  SqliteStorage::SqliteStorage(const std::filesystem::path& path, const ConfigurationLimits limits)
    : _limits{limits}
  {
    _limits.validate();
    const auto utf8_path{path.u8string()};
    sqlite3* db{nullptr};
    const auto result{
      sqlite3_open_v2(reinterpret_cast<const char*>(utf8_path.c_str()), &db,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr)
    };
    _db.reset(db);
    check(db, result, "open database");
    check(db, sqlite3_busy_timeout(db, 5000), "set busy timeout");
    const bool initialize{is_empty_database(db)};
    if (!initialize)
    {
      check_schema(db, _limits);
    }
    {
      const Statement journal_mode{db, "PRAGMA journal_mode = WAL"};
      if (!journal_mode.next() || journal_mode.bytes(0) != "wal")
      {
        throw std::runtime_error{"SQLite storage requires WAL mode"};
      }
    }
    execute_sql(db, "PRAGMA synchronous = FULL", "set synchronous mode");
    execute_sql(db, "PRAGMA foreign_keys = ON", "enable foreign keys");
    {
      const Statement foreign_keys{db, "PRAGMA foreign_keys"};
      if (!foreign_keys.next() || foreign_keys.integer(0) != 1)
      {
        throw std::runtime_error{"SQLite storage requires foreign key support"};
      }
    }
    if (initialize)
    {
      const Transaction transaction{db};
      // A concurrent opener may already have initialized this file.
      if (is_empty_database(db))
      {
        execute_sql(db, kSchema, "initialize storage schema");
        insert_initial_raft_state(db, _limits);
      }
      else
      {
        check_schema(db, _limits);
      }
      transaction.commit();
    }
  }

  SqliteStorage::~SqliteStorage() noexcept = default;

  const ConfigurationLimits& SqliteStorage::limits() const noexcept
  {
    return _limits;
  }

  void SqliteStorage::CloseDatabase::operator()(sqlite3* db) const noexcept
  {
    sqlite3_close(db);
  }

  SqliteStorage::RaftMutationResult SqliteStorage::apply_raft_mutation(
    const Mutation& mutation, const std::span<const std::uint8_t> command_hash, const ApplyContext context)
  {
    if (command_hash.size() != kSha256Length)
    {
      throw std::invalid_argument{"Raft command hash must be SHA-256"};
    }
    const std::lock_guard lock{_mutex};
    auto* db{_db.get()};
    const Transaction transaction{db};
    const auto now{advance_applied_index(db, context)};
    reclaim_expired_results(db, now);
    const auto issued{mutation.uuid.timestamp_ms()};
    RaftMutationResult applied;
    // Check time first, regardless of whether a stale result still exists.
    // The UUIDv7 time is a 48-bit nonnegative value, so both operations fit i64.
    if (!issued || *issued - now > entity::kMaxWriteClockLeadMs)
    {
      applied.result = WriteResult{WriteStatus::kInvalidTimestamp};
    }
    else if (*issued + entity::kWriteLifetimeMs <= now)
    {
      applied.result = WriteResult{WriteStatus::kExpired};
    }
    // A valid retry replays the original outcome before checking the current version.
    else if (const auto previous{find_request_result(db, mutation.uuid)})
    {
      applied.result = std::ranges::equal(command_hash, previous->command_hash)
        ? previous->result : WriteResult{WriteStatus::kRequestConflict};
    }
    else
    {
      const auto size{mutation.value ? std::optional{mutation.value->size()} : std::nullopt};
      const auto previous_row{lookup_row(db, mutation)};
      if (!mutation.condition.matches(previous_row.revision))
      {
        applied.result = WriteResult{WriteStatus::kVersionConflict};
      }
      else if (!tcp::state_fits_frame(mutation.application_name.size(), mutation.key.size(), size))
      {
        applied.result = WriteResult{WriteStatus::kRejected};
      }
      else if (!account_for_change(db, mutation, previous_row))
      {
        applied.result = WriteResult{WriteStatus::kCapacityExceeded};
      }
      else
      {
        applied.data_changed = write_configuration(db, mutation, context.log_index);
        applied.result = WriteResult{WriteStatus::kApplied, context.log_index};
      }
      insert_request_result(db, mutation.uuid, command_hash, applied.result.status(), context.log_index);
    }
    transaction.commit();
    return applied;
  }

  entity::ConfigurationState SqliteStorage::read_state(const std::string_view application_name,
                                                        const std::string_view key) const
  {
    const std::lock_guard lock{_mutex};
    return load_state(_db.get(), application_name, key);
  }

  entity::ConfigurationState SqliteStorage::apply_raft_get(const std::string_view application_name,
                                                           const std::string_view key,
                                                           const ApplyContext context)
  {
    const std::lock_guard lock{_mutex};
    auto* db{_db.get()};
    const Transaction transaction{db};
    advance_applied_index(db, context);
    auto result{load_state(db, application_name, key)};
    transaction.commit();
    return result;
  }

  void SqliteStorage::apply_raft_progress(const std::int64_t log_index)
  {
    const std::lock_guard lock{_mutex};
    auto* db{_db.get()};
    const Transaction transaction{db};
    advance_applied_index(db, {log_index, 0});
    transaction.commit();
  }

  std::int64_t SqliteStorage::raft_applied_index() const
  {
    const std::lock_guard lock{_mutex};
    return read_raft_state(_db.get()).applied_index;
  }

  std::optional<SqliteStorage::RaftCheckpoint> SqliteStorage::raft_checkpoint() const
  {
    const std::lock_guard lock{_mutex};
    auto checkpoint{read_raft_state(_db.get()).checkpoint};
    if (checkpoint.log_index == 0)
    {
      return std::nullopt;
    }
    return checkpoint;
  }

  void SqliteStorage::record_raft_checkpoint(const RaftCheckpoint& checkpoint)
  {
    validate_checkpoint(checkpoint);
    const std::lock_guard lock{_mutex};
    auto* db{_db.get()};
    const Transaction transaction{db};
    const Statement update{
      db, R"sql(
      UPDATE raft_state SET snapshot_log_index = ?1, snapshot_log_term = ?2, snapshot_metadata = ?3
      WHERE id = 1 AND applied_index = ?1
        AND (snapshot_log_index < ?1 OR (snapshot_log_term = ?2 AND snapshot_metadata = ?3))
    )sql"
    };
    update.bind(1, static_cast<std::int64_t>(checkpoint.log_index));
    update.bind(2, static_cast<std::int64_t>(checkpoint.log_term));
    update.bind_bytes(3, {reinterpret_cast<const char*>(checkpoint.metadata.data()), checkpoint.metadata.size()});
    update.execute();
    if (sqlite3_changes(db) != 1)
    {
      throw std::runtime_error{"Raft checkpoint does not match the applied prefix"};
    }
    transaction.commit();
  }

  SqliteStorage::ReadSnapshot::ReadSnapshot(const std::filesystem::path& database, const std::int64_t expected_index)
  {
    const auto path{database.u8string()};
    sqlite3* db{nullptr};
    const auto result{sqlite3_open_v2(reinterpret_cast<const char*>(path.c_str()), &db, SQLITE_OPEN_READONLY, nullptr)};
    _db.reset(db);
    check(db, result, "open snapshot reader");
    check(db, sqlite3_busy_timeout(db, 5000), "set snapshot reader timeout");
    execute_sql(db, "BEGIN", "start snapshot read");
    // BEGIN alone does not fix a WAL read view. The first SELECT does.
    if (read_raft_state(db).applied_index != expected_index)
    {
      throw std::runtime_error{"SQLite state no longer matches the requested Raft index"};
    }
  }

  void SqliteStorage::ReadSnapshot::backup_to(const std::filesystem::path& destination) const
  {
    const auto utf8_path{destination.u8string()};
    sqlite3* raw_destination{nullptr};
    const auto open_result{
      sqlite3_open_v2(reinterpret_cast<const char*>(utf8_path.c_str()), &raw_destination,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr)
    };
    const std::unique_ptr<sqlite3, decltype(&sqlite3_close)> destination_db{raw_destination, sqlite3_close};
    check(raw_destination, open_result, "open backup destination");
    execute_sql(raw_destination, "PRAGMA synchronous = FULL", "set backup synchronous mode");

    copy_database(_db.get(), raw_destination);
    // Only the main file is transferred. Opening it on the receiver must not
    // depend on a WAL or create read-only WAL sidecars next to the pending file.
    const Statement journal_mode{raw_destination, "PRAGMA journal_mode = DELETE"};
    if (!journal_mode.next() || journal_mode.bytes(0) != "delete")
    {
      throw std::runtime_error{"SQLite snapshot export requires a self-contained database"};
    }
  }

  void SqliteStorage::restore_raft_snapshot(const std::filesystem::path& image, const RaftCheckpoint& checkpoint)
  {
    validate_checkpoint(checkpoint);
    const std::lock_guard lock{_mutex};
    const auto utf8_path{image.u8string()};
    sqlite3* raw_source{nullptr};
    const auto open_result{
      sqlite3_open_v2(reinterpret_cast<const char*>(utf8_path.c_str()), &raw_source, SQLITE_OPEN_READONLY, nullptr)
    };
    const std::unique_ptr<sqlite3, CloseDatabase> source_db{raw_source};
    check(raw_source, open_result, "open Raft snapshot image");
    execute_sql(raw_source, "BEGIN", "pin incoming snapshot");
    check_schema(raw_source, _limits);
    const auto source{read_raft_state(raw_source)};
    if (source.applied_index != static_cast<std::int64_t>(checkpoint.log_index) || source.checkpoint != checkpoint)
    {
      throw std::runtime_error{"Raft snapshot image does not match its checkpoint"};
    }
    if (read_raft_state(_db.get()).applied_index >= source.applied_index)
    {
      throw std::runtime_error{"Raft snapshot must advance the applied prefix"};
    }
    copy_database(raw_source, _db.get());
    const auto restored{read_raft_state(_db.get())};
    if (restored.applied_index != source.applied_index || restored.checkpoint != checkpoint)
    {
      throw std::runtime_error{"restored Raft snapshot has an unexpected checkpoint"};
    }
  }
}
