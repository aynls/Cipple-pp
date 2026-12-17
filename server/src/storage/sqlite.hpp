#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>

struct sqlite3;
struct sqlite3_stmt;

namespace cipple
{
  class Uuid;
}

namespace cipple::sqlite
{
  [[noreturn]] void throw_sqlite(sqlite3* db, int error, const char* operation);
  void check(sqlite3* db, int result, const char* operation);
  void execute_sql(sqlite3* db, const char* sql, const char* operation);

  struct Close
  {
    void operator()(sqlite3* db) const noexcept;
  };

  using Database = std::unique_ptr<sqlite3, Close>;

  Database open(const std::filesystem::path& path, int flags, const char* operation);
  void configure_live_database(sqlite3* db);

  class Statement final
  {
  public:
    Statement(sqlite3* db, const char* sql);
    ~Statement() noexcept;
    Statement(const Statement&) = delete;
    Statement& operator=(const Statement&) = delete;

    void bind(int index, std::int64_t value) const;
    void bind(int index, const Uuid& uuid) const;
    void bind_text(int index, std::string_view value) const;
    void bind_bytes(int index, std::string_view value) const;
    void bind_blob(int index, const void* data, std::size_t size) const;

    bool next() const;
    void execute() const;
    void reset() const;

    bool is_null(int column) const noexcept;
    int type(int column) const noexcept;
    std::int64_t integer(int column) const noexcept;
    // The view expires on step, reset, conversion or destruction.
    std::string_view bytes(int column) const;
    std::string text(int column) const;

  private:
    sqlite3* db() const noexcept;
    sqlite3_stmt* _stmt{nullptr};
  };

  class Transaction final
  {
  public:
    explicit Transaction(sqlite3* db);
    ~Transaction() noexcept;
    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;

    void commit() const;

  private:
    sqlite3* _db;
  };
}
