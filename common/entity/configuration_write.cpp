#include "configuration_write.hpp"

#include <stdexcept>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"

namespace cipple::entity
{
  WriteCondition::WriteCondition() noexcept = default;

  WriteCondition::WriteCondition(const std::int64_t expected) noexcept : _expected{expected}
  {
  }

  WriteCondition WriteCondition::if_absent() noexcept
  {
    return WriteCondition{0};
  }

  WriteCondition WriteCondition::if_revision(const std::int64_t revision)
  {
    if (revision <= 0)
    {
      throw std::invalid_argument{"Expected modification revision must be positive"};
    }
    return WriteCondition{revision};
  }

  bool WriteCondition::unconditional() const noexcept
  {
    return _expected == -1;
  }

  bool WriteCondition::matches(const std::optional<std::int64_t> modified) const noexcept
  {
    return unconditional() || _expected == modified.value_or(0);
  }

  bool WriteCondition::operator==(const WriteCondition&) const noexcept = default;

  void WriteCondition::encode(tcp::BufferWriter& writer) const
  {
    writer.write_i64(_expected);
  }

  WriteCondition WriteCondition::decode(tcp::BufferReader& reader)
  {
    const auto expected{reader.read_i64()};
    if (expected < -1)
    {
      throw std::invalid_argument{"Invalid write condition"};
    }
    return WriteCondition{expected};
  }

  WriteResult::WriteResult() noexcept = default;

  WriteResult::WriteResult(const WriteStatus status, const std::optional<std::int64_t> revision)
    : _status{status}
      , _revision{revision}
  {
    if (status > WriteStatus::kCapacityExceeded || success() != revision.has_value()
        || (revision && *revision <= 0))
    {
      throw std::invalid_argument{"Invalid write result"};
    }
  }

  WriteStatus WriteResult::status() const noexcept
  {
    return _status;
  }

  bool WriteResult::success() const noexcept
  {
    return _status == WriteStatus::kApplied;
  }

  std::optional<std::int64_t> WriteResult::revision() const noexcept
  {
    return _revision;
  }

  bool WriteResult::operator==(const WriteResult&) const noexcept = default;

  void WriteResult::encode(tcp::BufferWriter& writer) const
  {
    writer.write_u8(static_cast<std::uint8_t>(_status));
    writer.write_i64(_revision.value_or(0));
  }

  WriteResult WriteResult::decode(tcp::BufferReader& reader)
  {
    const auto status{static_cast<WriteStatus>(reader.read_u8())};
    const auto revision{reader.read_i64()};
    return WriteResult{status, revision == 0 ? std::nullopt : std::optional{revision}};
  }
}
