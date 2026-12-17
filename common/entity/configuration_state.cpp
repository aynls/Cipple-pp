#include "configuration_state.hpp"

#include <stdexcept>
#include <utility>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"

namespace cipple::entity
{
  bool key_fits(const ConfigKey& key, const std::size_t max_bytes) noexcept
  {
    return key.first.size() <= max_bytes && key.second.size() <= max_bytes - key.first.size();
  }

  StateRevision::StateRevision(const std::int64_t observed, const std::optional<std::int64_t> modified)
    : _observed{observed}
      , _modified{modified}
  {
    if (observed < 0 || (modified && (*modified <= 0 || *modified > observed)))
    {
      throw std::invalid_argument{"invalid configuration revision"};
    }
  }

  std::int64_t StateRevision::observed() const noexcept
  {
    return _observed;
  }

  std::optional<std::int64_t> StateRevision::modified() const noexcept
  {
    return _modified;
  }

  bool StateRevision::operator==(const StateRevision&) const noexcept = default;

  void StateRevision::encode(tcp::BufferWriter& writer) const
  {
    writer.write_i64(_observed);
    writer.write_i64(_modified.value_or(0));
  }

  StateRevision StateRevision::decode(tcp::BufferReader& reader)
  {
    const auto observed{reader.read_i64()};
    const auto modified{reader.read_i64()};
    return {observed, modified == 0 ? std::nullopt : std::optional{modified}};
  }

  ConfigurationState::ConfigurationState(std::string application_name, std::string key, StateRevision revision,
                                         std::optional<std::string> value)
    : _application_name{std::move(application_name)}
      , _key{std::move(key)}
      , _revision{revision}
      , _value{std::move(value)}
  {
    if (_revision.modified().has_value() != _value.has_value())
    {
      throw std::invalid_argument{"configuration value and modification revision disagree"};
    }
  }

  const std::string& ConfigurationState::application_name() const noexcept
  {
    return _application_name;
  }

  const std::string& ConfigurationState::key() const noexcept
  {
    return _key;
  }

  const StateRevision& ConfigurationState::revision() const noexcept
  {
    return _revision;
  }

  const std::optional<std::string>& ConfigurationState::value() const noexcept
  {
    return _value;
  }

  bool ConfigurationState::operator==(const ConfigurationState&) const noexcept = default;

  void ConfigurationState::encode(tcp::BufferWriter& writer) const
  {
    writer.write_string(_application_name);
    writer.write_string(_key);
    _revision.encode(writer);
    if (_value)
    {
      writer.write_string(*_value);
    }
  }

  ConfigurationState ConfigurationState::decode(tcp::BufferReader& reader)
  {
    auto application{reader.read_string()};
    auto key{reader.read_string()};
    const auto revision{StateRevision::decode(reader)};
    std::optional<std::string> value;
    if (revision.modified())
    {
      value = reader.read_string();
    }
    return {std::move(application), std::move(key), revision, std::move(value)};
  }
}
