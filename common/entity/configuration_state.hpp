#pragma once
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <utility>

namespace cipple::tcp
{
  class BufferReader;
  class BufferWriter;
}

namespace cipple::entity
{
  using ConfigKey = std::pair<std::string, std::string>;

  inline constexpr std::size_t kDefaultSubscriptionsPerConnection{256};
  inline constexpr std::size_t kDefaultSubscriptionKeyBytes{1024};

  bool key_fits(const ConfigKey& key, std::size_t max_bytes) noexcept;

  // A missing modification revision denotes a known absence at the observed
  // index. A subscriber with no observation at all holds no StateRevision.
  class StateRevision final
  {
  public:
    StateRevision(std::int64_t observed, std::optional<std::int64_t> modified);

    std::int64_t observed() const noexcept;
    std::optional<std::int64_t> modified() const noexcept;
    bool operator==(const StateRevision&) const noexcept;

    void encode(tcp::BufferWriter& writer) const;
    static StateRevision decode(tcp::BufferReader& reader);

  private:
    std::int64_t _observed;
    std::optional<std::int64_t> _modified;
  };

  class ConfigurationState final
  {
  public:
    ConfigurationState(std::string application_name, std::string key, StateRevision revision,
                       std::optional<std::string> value);

    const std::string& application_name() const noexcept;
    const std::string& key() const noexcept;
    const StateRevision& revision() const noexcept;
    const std::optional<std::string>& value() const noexcept;
    bool operator==(const ConfigurationState&) const noexcept;

    void encode(tcp::BufferWriter& writer) const;
    static ConfigurationState decode(tcp::BufferReader& reader);

  private:
    std::string _application_name;
    std::string _key;
    StateRevision _revision;
    std::optional<std::string> _value;
  };
}
