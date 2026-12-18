#pragma once
#include <memory>
#include <string>

#include "protocol/message.hpp"

namespace cipple::tcp
{
  class BufferReader;
}

namespace cipple::message
{
  inline constexpr std::uint16_t kMaxMembers{64};

  enum class Role : std::uint8_t { kDirect, kCaptain, kMember, kBusy };
  enum class Admission : std::uint8_t { kReady, kConsumed, kReport };

  class JoinRequest final : public Message
  {
  public:
    JoinRequest(Uuid id, std::uint16_t port, std::uint32_t slots, bool resume);
    std::uint16_t port() const noexcept;
    std::uint32_t slots() const noexcept;
    bool resume() const noexcept;
    static std::unique_ptr<JoinRequest> decode(tcp::BufferReader& reader);

  private:
    void encode_fields(tcp::BufferWriter& writer) const override;
    std::uint16_t _port;
    std::uint32_t _slots;
    bool _resume;
  };

  class JoinResponse final : public Message
  {
  public:
    JoinResponse(Uuid id, Role role, std::string address, std::uint16_t port, Uuid token);
    Role role() const noexcept;
    const std::string& address() const noexcept;
    std::uint16_t port() const noexcept;
    Uuid token() const noexcept;
    static std::unique_ptr<JoinResponse> decode(tcp::BufferReader& reader);

  private:
    void encode_fields(tcp::BufferWriter& writer) const override;
    Role _role;
    std::string _address;
    std::uint16_t _port;
    Uuid _token;
  };

  class MemberAdmission final : public Message
  {
  public:
    explicit MemberAdmission(Uuid id);
    static std::unique_ptr<MemberAdmission> decode(tcp::BufferReader& reader);

  private:
    void encode_fields(tcp::BufferWriter& writer) const override;
  };

  class MemberHello final : public Message
  {
  public:
    explicit MemberHello(Uuid id);
    static std::unique_ptr<MemberHello> decode(tcp::BufferReader& reader);

  private:
    void encode_fields(tcp::BufferWriter& writer) const override;
  };

  class MemberWelcome final : public Message
  {
  public:
    explicit MemberWelcome(Uuid id);
    static std::unique_ptr<MemberWelcome> decode(tcp::BufferReader& reader);

  private:
    void encode_fields(tcp::BufferWriter& writer) const override;
  };

  class CaptainStatus final : public Message
  {
  public:
    CaptainStatus(Uuid id, Admission phase, std::uint32_t used);
    Admission phase() const noexcept;
    std::uint32_t used() const noexcept;
    static std::unique_ptr<CaptainStatus> decode(tcp::BufferReader& reader);

  private:
    void encode_fields(tcp::BufferWriter& writer) const override;
    Admission _phase;
    std::uint32_t _used;
  };
}
