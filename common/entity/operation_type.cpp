#include "operation_type.hpp"

namespace cipple::entity
{
  std::string_view operation_type_wire_name(const OperationType type) noexcept
  {
    switch (type)
    {
    case OperationType::kUpdate:
      return "update";
    case OperationType::kDelete:
      return "delete";
    }
    return {};
  }

  std::optional<OperationType> operation_type_parse(const std::string_view name) noexcept
  {
    if (name == "update")
    {
      return OperationType::kUpdate;
    }
    if (name == "delete")
    {
      return OperationType::kDelete;
    }
    return std::nullopt;
  }
}
