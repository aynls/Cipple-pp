#include "storage/sqlite.hpp"

#include <sqlite3.h>

#include <iostream>
#include <stdexcept>

#include "uuid.hpp"

namespace cipple::sqlite
{
  namespace
  {
    constexpr int kBusyTimeoutMs{5000};
    constexpr int kWalPressureBytes{64 << 20};

    int try_reset(sqlite3* db) noexcept
    {
      // An active reader must not stall NuRaft with the ordinary busy timeout.
      sqlite3_busy_timeout(db, 0);
      const auto result{sqlite3_wal_checkpoint_v2(db, "main", SQLITE_CHECKPOINT_TRUNCATE, nullptr, nullptr)};
      sqlite3_busy_timeout(db, kBusyTimeoutMs);
      return result;
    }
  }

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

  bool is_empty_database(sqlite3* db)
  {
    return !Statement{db, "SELECT 1 FROM sqlite_schema LIMIT 1"}.next();
  }

  void Close::operator()(sqlite3* db) const noexcept
  {
    sqlite3_close(db);
  }

  Database open(const std::filesystem::path& path, const int flags, const char* operation)
  {
    const auto name{path.u8string()};
    sqlite3* handle{nullptr};
    const int result{sqlite3_open_v2(reinterpret_cast<const char*>(name.c_str()), &handle,
                                     flags | SQLITE_OPEN_FULLMUTEX, nullptr)};
    Database db{handle};
    check(handle, result, operation);
    check(handle, sqlite3_busy_timeout(handle, kBusyTimeoutMs), "set busy timeout");
    return db;
  }

  void Wal::configure(sqlite3* db)
  {
    // Enable pointer maps before the first table is created. Freed pages are
    // truncated at commit, and the next completed checkpoint shrinks the file.
    execute_sql(db, "PRAGMA auto_vacuum = FULL", "enable automatic page reclamation");
    {
      const Statement vacuum{db, "PRAGMA auto_vacuum"};
      if (!vacuum.next() || vacuum.integer(0) != 1)
      {
        throw std::runtime_error{"SQLite storage requires auto_vacuum=FULL on a fresh database"};
      }
    }
    {
      const Statement journal_mode{db, "PRAGMA journal_mode = WAL"};
      if (!journal_mode.next() || journal_mode.bytes(0) != "wal")
      {
        throw std::runtime_error{"SQLite storage requires WAL mode"};
      }
    }
    // This is the retained size after a successful WAL reset. Active readers
    // can still prevent a reset while holding an older snapshot.
    execute_sql(db, "PRAGMA journal_size_limit = 4194304", "limit retained journals");
    execute_sql(db, "PRAGMA synchronous = FULL", "set synchronous mode");
    execute_sql(db, "PRAGMA foreign_keys = ON", "enable foreign keys");
    const Statement synchronous{db, "PRAGMA synchronous"};
    const Statement foreign_keys{db, "PRAGMA foreign_keys"};
    if (!synchronous.next() || synchronous.integer(0) != 2 || !foreign_keys.next() || !foreign_keys.integer(0))
    {
      throw std::runtime_error{"SQLite storage requires synchronous=FULL and foreign key support"};
    }
    const Statement page_size{db, "PRAGMA page_size"};
    if (!page_size.next() || page_size.integer(0) <= 0)
    {
      throw std::runtime_error{"SQLite storage requires a valid page size"};
    }
    _max_pages = static_cast<int>(kWalPressureBytes / (page_size.integer(0) + 24));
    sqlite3_wal_hook(db, &Wal::on_commit, this);
  }

  int Wal::on_commit(void* context, sqlite3* db, const char* name, const int pages) noexcept
  {
    // Installing a hook replaces SQLite's automatic checkpoint. Preserve its
    // passive behavior and never report an already committed write as failed.
    auto& wal{*static_cast<Wal*>(context)};
    if (pages >= wal._max_pages)
    {
      // A large prefix deletion can cross the threshold in a single commit.
      // Only throttle if SQLite actually fails to reset the WAL.
      wal._blocked.store(try_reset(db) != SQLITE_OK);
    }
    else if (pages >= 1000)
    {
      sqlite3_wal_checkpoint_v2(db, name, SQLITE_CHECKPOINT_PASSIVE, nullptr, nullptr);
    }
    return SQLITE_OK;
  }

  bool Wal::ready(sqlite3* db, std::mutex& mutex)
  {
    if (!_blocked.load())
    {
      return true;
    }
    const std::unique_lock lock{mutex, std::try_to_lock};
    if (!lock)
    {
      return false;
    }
    if (!_blocked.load())
    {
      return true;
    }
    const auto now{std::chrono::steady_clock::now()};
    if (now < _retry_at)
    {
      return false;
    }

    const auto result{try_reset(db)};
    if (result != SQLITE_OK)
    {
      if (_retry_at == std::chrono::steady_clock::time_point{})
      {
        std::cerr << "Pausing new Raft entries until SQLite can reset the WAL ("
                  << sqlite3_errstr(result) << ")\n";
      }
      _retry_at = now + std::chrono::milliseconds{250};
      return false;
    }
    _retry_at = {};
    _blocked.store(false);
    return true;
  }

  Statement::Statement(sqlite3* db, const char* sql)
  {
    check(db, sqlite3_prepare_v2(db, sql, -1, &_stmt, nullptr), "prepare statement");
  }

  Statement::~Statement() noexcept
  {
    sqlite3_finalize(_stmt);
  }

  sqlite3* Statement::db() const noexcept
  {
    return sqlite3_db_handle(_stmt);
  }

  void Statement::bind(const int index, const std::int64_t value) const
  {
    check(db(), sqlite3_bind_int64(_stmt, index, value), "bind integer");
  }

  void Statement::bind(const int index, const Uuid& uuid) const
  {
    const auto& bytes{uuid.bytes()};
    bind_blob(index, bytes.data(), bytes.size());
  }

  void Statement::bind_text(const int index, const std::string_view value) const
  {
    const auto* data{value.empty() ? "" : value.data()};
    check(db(), sqlite3_bind_text64(_stmt, index, data, value.size(), SQLITE_TRANSIENT, SQLITE_UTF8), "bind text");
  }

  void Statement::bind_bytes(const int index, const std::string_view value) const
  {
    bind_blob(index, value.data(), value.size());
  }

  void Statement::bind_blob(const int index, const void* data, const std::size_t size) const
  {
    // A null pointer tells SQLite to bind NULL, distinct from a zero-byte BLOB.
    check(db(), sqlite3_bind_blob64(_stmt, index, size ? data : "", size, SQLITE_TRANSIENT), "bind bytes");
  }

  bool Statement::next() const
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

  void Statement::execute() const
  {
    if (next())
    {
      throw std::runtime_error{"SQLite write unexpectedly returned a row"};
    }
  }

  void Statement::reset() const
  {
    check(db(), sqlite3_reset(_stmt), "reset statement");
  }

  bool Statement::is_null(const int column) const noexcept
  {
    return type(column) == SQLITE_NULL;
  }

  int Statement::type(const int column) const noexcept
  {
    return sqlite3_column_type(_stmt, column);
  }

  std::int64_t Statement::integer(const int column) const noexcept
  {
    return sqlite3_column_int64(_stmt, column);
  }

  std::string_view Statement::bytes(const int column) const
  {
    const auto* data{static_cast<const char*>(sqlite3_column_blob(_stmt, column))};
    if (!data)
    {
      if (sqlite3_errcode(db()) == SQLITE_NOMEM)
      {
        throw_sqlite(db(), SQLITE_NOMEM, "read column");
      }
      return {};
    }
    return {data, static_cast<std::size_t>(sqlite3_column_bytes(_stmt, column))};
  }

  std::string Statement::text(const int column) const
  {
    return std::string{bytes(column)};
  }

  Transaction::Transaction(sqlite3* db, const Mode mode) : _db{db}
  {
    execute_sql(_db, mode == Mode::kImmediate ? "BEGIN IMMEDIATE" : "BEGIN", "begin transaction");
  }

  Transaction::~Transaction() noexcept
  {
    if (!sqlite3_get_autocommit(_db))
    {
      sqlite3_exec(_db, "ROLLBACK", nullptr, nullptr, nullptr);
    }
  }

  void Transaction::commit() const
  {
    execute_sql(_db, "COMMIT", "commit transaction");
  }
}
