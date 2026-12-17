#include "sqlite_storage.hpp"

#include <sqlite3.h>

#include <algorithm>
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
        status INTEGER NOT NULL CHECK (status IN (0, 1, 2)),
        log_index INTEGER NOT NULL CHECK (log_index > 0)
      ) WITHOUT ROWID;

      CREATE TABLE raft_state (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        applied_index INTEGER NOT NULL,
        applied_time_ms INTEGER NOT NULL DEFAULT 0 CHECK (applied_time_ms >= 0),
        snapshot_log_index INTEGER NOT NULL,
        snapshot_log_term INTEGER NOT NULL,
        snapshot_file_size INTEGER NOT NULL,
        snapshot_sha256 BLOB,
        snapshot_metadata BLOB,
        CHECK (
          (snapshot_log_index = 0 AND snapshot_log_term = 0 AND snapshot_file_size = 0
            AND snapshot_sha256 IS NULL AND snapshot_metadata IS NULL)
          OR (snapshot_log_index > 0 AND snapshot_file_size > 0
            AND typeof(snapshot_sha256) = 'blob' AND length(snapshot_sha256) = 32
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

    void check_schema(sqlite3* db)
    {
      execute_sql(db, R"sql(
        SELECT application_name, key, value, modification_revision FROM configuration LIMIT 0;
        SELECT uuid, command_hash, status, log_index FROM request_result LIMIT 0;
        SELECT id, applied_index, applied_time_ms,
               snapshot_log_index, snapshot_log_term, snapshot_file_size,
               snapshot_sha256, snapshot_metadata
          FROM raft_state LIMIT 0;
      )sql", "check storage schema");
    }

    struct RaftStateRow
    {
      std::int64_t applied_index{0};
      SqliteStorage::RaftSnapshotInfo snapshot;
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
               snapshot_log_index, snapshot_log_term, snapshot_file_size,
               snapshot_sha256, snapshot_metadata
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
      const auto snapshot_size{query.integer(3)};
      if (snapshot_index < 0 || snapshot_term < 0 || snapshot_size < 0)
      {
        throw std::runtime_error{"Raft snapshot state contains a negative value"};
      }
      state.snapshot.log_index = static_cast<std::uint64_t>(snapshot_index);
      state.snapshot.log_term = static_cast<std::uint64_t>(snapshot_term);
      state.snapshot.file_size = static_cast<std::uint64_t>(snapshot_size);
      if (snapshot_index != 0)
      {
        state.snapshot.sha256 = copy_sha256(query.bytes(4), "raft_state.snapshot_sha256");
        const auto metadata{query.bytes(5)};
        state.snapshot.metadata.assign(metadata.begin(), metadata.end());
        if (state.snapshot.metadata.empty())
        {
          throw std::runtime_error{"Raft snapshot metadata is empty"};
        }
      }
      return state;
    }

    void insert_initial_raft_state(sqlite3* db)
    {
      const Statement insert{
        db, R"sql(
        INSERT INTO raft_state(id, applied_index,
                               snapshot_log_index, snapshot_log_term, snapshot_file_size,
                               snapshot_sha256, snapshot_metadata)
        VALUES (1, 0, 0, 0, 0, NULL, NULL)
      )sql"
      };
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

    bool condition_matches(sqlite3* db, const Mutation& mutation)
    {
      if (mutation.condition.unconditional())
      {
        return true;
      }
      const Statement query{db, "SELECT modification_revision FROM configuration WHERE application_name = ?1 AND key = ?2"};
      bind_key(query, mutation.application_name, mutation.key);
      return mutation.condition.matches(query.next() ? std::optional{query.integer(0)} : std::nullopt);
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

    void validate_snapshot_info(const SqliteStorage::RaftSnapshotInfo& snapshot)
    {
      constexpr auto max{static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())};
      if (snapshot.log_index == 0 || snapshot.log_index > max || snapshot.log_term > max ||
        snapshot.file_size == 0 || snapshot.file_size > max || snapshot.metadata.empty())
      {
        throw std::invalid_argument{"invalid Raft snapshot metadata"};
      }
    }
  }

  SqliteStorage::SqliteStorage(const std::filesystem::path& path)
  {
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
      check_schema(db);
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
        insert_initial_raft_state(db);
      }
      else
      {
        check_schema(db);
      }
      transaction.commit();
    }
  }

  SqliteStorage::~SqliteStorage() noexcept = default;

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
      if (!condition_matches(db, mutation))
      {
        applied.result = WriteResult{WriteStatus::kVersionConflict};
      }
      else if (tcp::state_fits_frame(mutation.application_name.size(), mutation.key.size(), size))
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

  std::optional<SqliteStorage::RaftSnapshotInfo> SqliteStorage::raft_snapshot_info() const
  {
    const std::lock_guard lock{_mutex};
    auto snapshot{read_raft_state(_db.get()).snapshot};
    if (snapshot.log_index == 0)
    {
      return std::nullopt;
    }
    return snapshot;
  }

  void SqliteStorage::record_raft_snapshot(const RaftSnapshotInfo& snapshot)
  {
    validate_snapshot_info(snapshot);
    const std::lock_guard lock{_mutex};
    auto* db{_db.get()};
    const Transaction transaction{db};
    const Statement update{
      db, R"sql(
      UPDATE raft_state SET snapshot_log_index = ?1, snapshot_log_term = ?2,
                            snapshot_file_size = ?3, snapshot_sha256 = ?4, snapshot_metadata = ?5
      WHERE id = 1
    )sql"
    };
    update.bind(1, static_cast<std::int64_t>(snapshot.log_index));
    update.bind(2, static_cast<std::int64_t>(snapshot.log_term));
    update.bind(3, static_cast<std::int64_t>(snapshot.file_size));
    const std::string_view digest{reinterpret_cast<const char*>(snapshot.sha256.data()), snapshot.sha256.size()};
    update.bind_bytes(4, digest);
    const std::string_view metadata{reinterpret_cast<const char*>(snapshot.metadata.data()), snapshot.metadata.size()};
    update.bind_bytes(5, metadata);
    update.execute();
    if (sqlite3_changes(db) != 1)
    {
      throw std::runtime_error{"Raft snapshot metadata update did not affect exactly one row"};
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

  void SqliteStorage::restore_raft_snapshot(const std::filesystem::path& image, const RaftSnapshotInfo& snapshot)
  {
    validate_snapshot_info(snapshot);
    {
      const std::lock_guard lock{_mutex};
      const auto utf8_path{image.u8string()};
      sqlite3* raw_source{nullptr};
      const auto open_result{
        sqlite3_open_v2(reinterpret_cast<const char*>(utf8_path.c_str()), &raw_source,
                        SQLITE_OPEN_READONLY, nullptr)
      };
      const std::unique_ptr<sqlite3, decltype(&sqlite3_close)> source_db{raw_source, sqlite3_close};
      check(raw_source, open_result, "open Raft snapshot image");
      check_schema(raw_source);
      if (read_raft_state(raw_source).applied_index != static_cast<std::int64_t>(snapshot.log_index))
      {
        throw std::runtime_error{"Raft snapshot image applied index does not match its metadata"};
      }

      copy_database(raw_source, _db.get());
      if (read_raft_state(_db.get()).applied_index != static_cast<std::int64_t>(snapshot.log_index))
      {
        throw std::runtime_error{"restored Raft snapshot has an unexpected applied index"};
      }
    }
    record_raft_snapshot(snapshot);
  }
}
