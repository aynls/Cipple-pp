#include "messages.hpp"

#include <stdexcept>
#include <utility>

#include "binary/buffer_reader.hpp"
#include "binary/buffer_writer.hpp"

namespace cipple::message
{
  namespace
  {
    std::uint16_t port_number(tcp::BufferReader& reader)
    {
      const auto value{reader.read_u32()};
      if (value > 65535)
      {
        throw std::invalid_argument{"invalid membership port"};
      }
      return static_cast<std::uint16_t>(value);
    }
  }

  JoinRequest::JoinRequest(Uuid id, std::uint16_t port, std::uint32_t slots, bool resume)
    : Message{MessageType::kJoinRequest, id}
      , _port{port}
      , _slots{slots}
      , _resume{resume}
  {
    if ((port == 0) != (slots == 0) || slots > kMaxMembers || (resume && !port))
    {
      throw std::invalid_argument{"invalid JoinRequest"};
    }
  }

  std::uint16_t JoinRequest::port() const noexcept
  {
    return _port;
  }

  std::uint32_t JoinRequest::slots() const noexcept
  {
    return _slots;
  }

  bool JoinRequest::resume() const noexcept
  {
    return _resume;
  }

  std::unique_ptr<JoinRequest> JoinRequest::decode(tcp::BufferReader& reader)
  {
    const auto id{Uuid::from_bytes(reader.read_fixed<16>())};
    const auto port{port_number(reader)};
    const auto slots{reader.read_u32()};
    const auto resume{reader.read_bool()};
    return std::make_unique<JoinRequest>(id, port, slots, resume);
  }

  void JoinRequest::encode_fields(tcp::BufferWriter& writer) const
  {
    writer.write_u32(_port);
    writer.write_u32(_slots);
    writer.write_bool(_resume);
  }

  JoinResponse::JoinResponse(Uuid id, Role role, std::string address, std::uint16_t port, Uuid token)
    : Message{MessageType::kJoinResponse, id}
      , _role{role}
      , _address{std::move(address)}
      , _port{port}
      , _token{token}
  {
    if (role > Role::kMember || (role == Role::kMember) != (port != 0) || _address.empty() != (port == 0))
    {
      throw std::invalid_argument{"invalid JoinResponse"};
    }
  }

  Role JoinResponse::role() const noexcept
  {
    return _role;
  }

  const std::string& JoinResponse::address() const noexcept
  {
    return _address;
  }

  std::uint16_t JoinResponse::port() const noexcept
  {
    return _port;
  }

  Uuid JoinResponse::token() const noexcept
  {
    return _token;
  }

  std::unique_ptr<JoinResponse> JoinResponse::decode(tcp::BufferReader& reader)
  {
    const auto id{Uuid::from_bytes(reader.read_fixed<16>())};
    const auto role{static_cast<Role>(reader.read_u8())};
    const auto address{reader.read_string()};
    const auto port{port_number(reader)};
    const auto token{Uuid::from_bytes(reader.read_fixed<16>())};
    return std::make_unique<JoinResponse>(id, role, address, port, token);
  }

  void JoinResponse::encode_fields(tcp::BufferWriter& writer) const
  {
    writer.write_u8(static_cast<std::uint8_t>(_role));
    writer.write_string(_address);
    writer.write_u32(_port);
    writer.write_bytes(_token.bytes());
  }

  MemberAdmission::MemberAdmission(Uuid id)
    : Message{MessageType::kMemberAdmission, id}
  {
  }

  std::unique_ptr<MemberAdmission> MemberAdmission::decode(tcp::BufferReader& reader)
  {
    const auto id{Uuid::from_bytes(reader.read_fixed<16>())};
    return std::make_unique<MemberAdmission>(id);
  }

  void MemberAdmission::encode_fields(tcp::BufferWriter&) const
  {
  }

  MemberHello::MemberHello(Uuid id)
    : Message{MessageType::kMemberHello, id}
  {
  }

  std::unique_ptr<MemberHello> MemberHello::decode(tcp::BufferReader& reader)
  {
    const auto id{Uuid::from_bytes(reader.read_fixed<16>())};
    return std::make_unique<MemberHello>(id);
  }

  void MemberHello::encode_fields(tcp::BufferWriter&) const
  {
  }

  MemberWelcome::MemberWelcome(Uuid id)
    : Message{MessageType::kMemberWelcome, id}
  {
  }

  std::unique_ptr<MemberWelcome> MemberWelcome::decode(tcp::BufferReader& reader)
  {
    const auto id{Uuid::from_bytes(reader.read_fixed<16>())};
    return std::make_unique<MemberWelcome>(id);
  }

  void MemberWelcome::encode_fields(tcp::BufferWriter&) const
  {
  }

  CaptainStatus::CaptainStatus(Uuid id, Admission phase, std::uint32_t used)
    : Message{MessageType::kCaptainStatus, id}
      , _phase{phase}
      , _used{used}
  {
    if (phase > Admission::kReport || used > kMaxMembers)
    {
      throw std::invalid_argument{"invalid CaptainStatus"};
    }
  }

  Admission CaptainStatus::phase() const noexcept
  {
    return _phase;
  }

  std::uint32_t CaptainStatus::used() const noexcept
  {
    return _used;
  }

  std::unique_ptr<CaptainStatus> CaptainStatus::decode(tcp::BufferReader& reader)
  {
    const auto id{Uuid::from_bytes(reader.read_fixed<16>())};
    const auto phase{static_cast<Admission>(reader.read_u8())};
    const auto used{reader.read_u32()};
    return std::make_unique<CaptainStatus>(id, phase, used);
  }

  void CaptainStatus::encode_fields(tcp::BufferWriter& writer) const
  {
    writer.write_u8(static_cast<std::uint8_t>(_phase));
    writer.write_u32(_used);
  }
}
