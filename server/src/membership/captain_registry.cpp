#include "captain_registry.hpp"

#include <stdexcept>
#include <utility>

#include "protocol/membership/messages.hpp"
#include "tcp/session.hpp"

namespace cipple::server
{
  void CaptainRegistry::attach(const std::uint64_t id, std::string address)
  {
    _unassigned.emplace(id, std::move(address));
  }

  void CaptainRegistry::detach(const std::uint64_t id) noexcept
  {
    _unassigned.erase(id);
    _captains.erase(id);
  }

  void CaptainRegistry::join(const std::uint64_t id, tcp::Session& session, const message::JoinRequest& request,
                             const Capacity capacity)
  {
    auto address{_unassigned.extract(id)};
    if (!address || address.mapped().empty())
    {
      throw std::invalid_argument{"invalid or repeated join"};
    }
    const auto token{Uuid::generate()};
    if (!request.resume() && capacity != Capacity::kBusy)
    {
      for (auto& [captain_id, captain] : _captains)
      {
        if (captain.used + captain.reservations.size() >= captain.slots)
        {
          continue;
        }
        const auto upstream{captain.session.lock()};
        if (!upstream || upstream->async_send(message::MemberAdmission{token}))
        {
          continue;
        }
        captain.reservations.emplace(token, Reservation{request.uuid(), session.weak_from_this(),
                                                        Clock::now() + std::chrono::seconds{5}});
        return; // Send the endpoint only after the captain has installed the token.
      }
    }

    auto role{message::Role::kDirect};
    if (capacity != Capacity::kOpen)
    {
      role = message::Role::kBusy;
    }
    else if (request.port())
    {
      role = message::Role::kCaptain;
      // Start full. A status report after listener startup enables admissions.
      _captains.emplace(id, Captain{session.weak_from_this(), std::move(address.mapped()), request.port(),
                                    request.slots(), request.slots(), {}});
    }
    if (session.async_send(message::JoinResponse{request.uuid(), role, {}, 0, token}))
    {
      session.close();
    }
  }

  void CaptainRegistry::status(const std::uint64_t id, const message::CaptainStatus& report)
  {
    auto& captain{_captains.at(id)};
    if (report.used() > captain.slots)
    {
      throw std::invalid_argument{"captain capacity exceeded"};
    }
    captain.used = report.used();
    auto& reservations{captain.reservations};
    const auto found{reservations.find(report.uuid())};
    if (found == reservations.end())
    {
      return;
    }
    if (report.phase() == message::Admission::kConsumed)
    {
      reservations.erase(found);
    }
    else if (report.phase() == message::Admission::kReady && found->second.deadline > Clock::now())
    {
      const auto member{found->second.member.lock()};
      found->second.member.reset();
      if (member && member->async_send(message::JoinResponse{found->second.request, message::Role::kMember,
                                                            captain.address, captain.port, report.uuid()}))
      {
        member->close();
      }
    }
  }

  void CaptainRegistry::expire() noexcept
  {
    const auto now{Clock::now()};
    for (auto& [id, captain] : _captains)
    {
      std::erase_if(captain.reservations, [now](const auto& entry) { return entry.second.deadline <= now; });
    }
  }
}
