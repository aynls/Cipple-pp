#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <string>

#include "uuid.hpp"

namespace cipple::tcp
{
  class Session;
}

namespace cipple::message
{
  class JoinRequest;
  class CaptainStatus;
}

namespace cipple::server
{
  // Local, transient membership. Reservations disappear on consumption or expiry.
  class CaptainRegistry final
  {
  public:
    enum class Capacity { kOpen, kReuseOnly, kBusy };

    void attach(std::uint64_t id, std::string address);
    void detach(std::uint64_t id) noexcept;
    void join(std::uint64_t id, tcp::Session& session, const message::JoinRequest& request, Capacity capacity);
    void status(std::uint64_t id, const message::CaptainStatus& report);
    void expire() noexcept;

  private:
    using Clock = std::chrono::steady_clock;
    struct Reservation
    {
      Uuid request;
      std::weak_ptr<tcp::Session> member;
      Clock::time_point deadline;
    };

    struct Captain
    {
      std::weak_ptr<tcp::Session> session;
      std::string address;
      std::uint16_t port;
      std::uint32_t slots;
      std::uint32_t used;
      std::map<Uuid, Reservation> reservations;
    };

    std::map<std::uint64_t, std::string> _unassigned;
    std::map<std::uint64_t, Captain> _captains;
  };
}
