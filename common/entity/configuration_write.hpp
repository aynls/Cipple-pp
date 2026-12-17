#pragma once
#include <cstdint>
#include <optional>

namespace cipple::tcp
{
  class BufferReader;
  class BufferWriter;
}

namespace cipple::entity
{
  // Default construction permits an unconditional PUT or DELETE.
  class WriteCondition final
  {
  public:
    WriteCondition() noexcept;
    static WriteCondition if_absent() noexcept;
    static WriteCondition if_revision(std::int64_t revision);

    bool unconditional() const noexcept;
    bool matches(std::optional<std::int64_t> modified) const noexcept;
    bool operator==(const WriteCondition&) const noexcept;

    void encode(tcp::BufferWriter& writer) const;
    static WriteCondition decode(tcp::BufferReader& reader);

  private:
    explicit WriteCondition(std::int64_t expected) noexcept;
    std::int64_t _expected{-1};
  };

  // PUT/DELETE validity is fixed by the UUIDv7 creation time. Changing the
  // transport timeout or reconnecting never extends this window.
  inline constexpr std::int64_t kWriteLifetimeMs{60'000};
  inline constexpr std::int64_t kMaxWriteClockLeadMs{5'000};

  enum class WriteStatus : std::uint8_t
  {
    kRejected = 0,
    kApplied = 1,
    kVersionConflict = 2,
    kRequestConflict = 3,
    kExpired = 4,
    kInvalidTimestamp = 5,
    kCapacityExceeded = 6,
  };

  class WriteResult final
  {
  public:
    WriteResult() noexcept;
    explicit WriteResult(WriteStatus status, std::optional<std::int64_t> revision = std::nullopt);

    WriteStatus status() const noexcept;
    bool success() const noexcept;
    // Successful retries return the original commit index, even after later writes.
    std::optional<std::int64_t> revision() const noexcept;
    bool operator==(const WriteResult&) const noexcept;

    void encode(tcp::BufferWriter& writer) const;
    static WriteResult decode(tcp::BufferReader& reader);

  private:
    WriteStatus _status{WriteStatus::kRejected};
    std::optional<std::int64_t> _revision;
  };
}
