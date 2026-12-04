#pragma once
#include <cstdint>
#include <string>
#include <variant>

#include "entity/atomic_operation.hpp"
#include "entity/operation_type.hpp"
#include "uuid.hpp"

namespace cipple::tcp
{
  class BufferReader;
  class BufferWriter;
}

namespace cipple::entity
{
  // 一条不可变的配置变更，版本取所属分片的 Raft 日志索引。
  // 负载为判别联合，operation_type() 由实际持有项推出；线上按 string 编码。
  class EntityMessage
  {
  public:
    struct Update
    {
      std::string value;
      bool operator==(const Update&) const = default;
    };

    struct IncrementalUpdate
    {
      Uuid base_message_uuid;
      AtomicOperation atomic_operation;
      std::string value;
      bool operator==(const IncrementalUpdate&) const = default;
    };

    struct Delete
    {
      bool operator==(const Delete&) const = default;
    };

    using Payload = std::variant<Update, IncrementalUpdate, Delete>;

    EntityMessage(Uuid uuid, std::string application_name, std::string key,
                  std::int64_t log_index, Payload payload);

    const Uuid& uuid() const noexcept; // 即线上 messageUuid 字段
    const std::string& application_name() const noexcept;
    const std::string& key() const noexcept;
    std::int64_t log_index() const noexcept;
    OperationType operation_type() const noexcept;
    const Payload& payload() const noexcept;
    bool operator==(const EntityMessage&) const = default;

    // 线上字段依次是实体 UUID、操作名、应用、键、操作负载和版本。
    void encode(tcp::BufferWriter& writer) const;
    static EntityMessage decode(tcp::BufferReader& reader);

  private:
    Uuid _uuid;
    std::string _application_name;
    std::string _key;
    std::int64_t _log_index;
    Payload _payload;
  };
}
