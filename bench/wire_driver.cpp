#include "benches.hpp"

#include <boost/asio.hpp>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "entity/configuration_state.hpp"
#include "protocol/heartbeat/heartbeat_request.hpp"
#include "protocol/subscription/dispatch_request.hpp"
#include "protocol/subscription/dispatch_response.hpp"
#include "protocol/message.hpp"
#include "protocol/message_type.hpp"
#include "protocol/configuration/put_request.hpp"
#include "protocol/configuration/put_response.hpp"
#include "protocol/subscription/subscribe_request.hpp"
#include "protocol/subscription/subscribe_response.hpp"
#include "tcp/session.hpp"
#include "uuid.hpp"

namespace
{
  namespace asio = boost::asio;
  using Clock = std::chrono::steady_clock;
  using cipple::Uuid;
  using cipple::tcp::Session;
  constexpr auto kHeartbeatInterval{std::chrono::seconds{5}};

  double pct(std::vector<double>& sorted, double q)
  {
    if (sorted.empty())
    {
      return 0;
    }
    std::sort(sorted.begin(), sorted.end());
    return sorted[std::min<std::size_t>(static_cast<std::size_t>(q * sorted.size()), sorted.size() - 1)];
  }

  // 与 wire_driver.py 相同的观察边界：t_publish 在发送 PUT 帧前，
  // t_recv 在解析出 DISPATCH 后、回 DISPATCH_RESP 前。
  struct Driver
  {
    asio::io_context io;
    asio::steady_timer pace{io};
    asio::steady_timer deadline{io};
    asio::steady_timer heartbeat{io};
    std::string app{"bench"}, key{"k"};
    std::size_t subs{1}, ops{20}, warmup{5}, value_bytes{256};
    std::chrono::milliseconds gap{50}, deadline_ms{15000};

    std::vector<std::shared_ptr<Session>> sub_sessions;
    std::shared_ptr<Session> pub_session;
    struct Publication
    {
      std::size_t index;
      std::int64_t revision{0};
      bool confirmed{false};
    };
    std::unordered_map<Uuid, Publication> publications;
    std::vector<Clock::time_point> t_pub;
    std::vector<double> lats;
    std::unordered_map<Session*, std::size_t> last_seen;
    std::size_t converged{0};
    std::size_t ready{0}, errors{0}, seq{0}, responses{0};
    bool pub_up{false}, started{false}, finished{false};
    Clock::time_point wall_start, last_pub, last_recv;

    std::size_t total_pairs() const noexcept { return subs * ops; }
    std::size_t total_puts() const noexcept { return warmup + ops; }

    void arm_deadline()
    {
      wall_start = Clock::now();
      deadline.expires_after(deadline_ms);
      deadline.async_wait([this](boost::system::error_code ec)
      {
        if (!ec)
        {
          ++errors;
          finish();
        }
      });
    }

    void schedule_heartbeats()
    {
      heartbeat.expires_after(kHeartbeatInterval);
      heartbeat.async_wait([this](const boost::system::error_code error)
      {
        if (error || finished)
        {
          return;
        }
        const auto ping{[this, now{Clock::now()}](const std::shared_ptr<Session>& session)
        {
          if (session && session->is_open() && now - session->last_enqueued() >= kHeartbeatInterval
              && session->async_send(cipple::message::HeartbeatRequest{Uuid::generate()}))
          {
            ++errors;
          }
        }};
        ping(pub_session);
        for (const auto& session : sub_sessions)
        {
          ping(session);
        }
        schedule_heartbeats();
      });
    }

    void connect_all(const asio::ip::tcp::endpoint& endpoint)
    {
      arm_deadline();
      schedule_heartbeats();
      for (std::size_t i{0}; i < subs; ++i)
      {
        connect(endpoint, [this](std::shared_ptr<Session> s)
        {
          sub_sessions.push_back(s);
          if (s->async_send(cipple::message::SubscribeRequest{Uuid::generate(), app, key}))
          {
            ++errors;
          }
        });
      }
      connect(endpoint, [this](std::shared_ptr<Session> s)
      {
        pub_session = s;
        pub_up = true;
        maybe_start();
      });
    }

    void connect(const asio::ip::tcp::endpoint& endpoint,
                 std::function<void(std::shared_ptr<Session>)> on_up)
    {
      auto socket{std::make_shared<asio::ip::tcp::socket>(io)};
      socket->async_connect(endpoint, [this, socket, on_up{std::move(on_up)}](boost::system::error_code ec)
      {
        if (ec)
        {
          ++errors;
          return;
        }
        on_up(Session::start(std::move(*socket), [this](Session& s, std::unique_ptr<cipple::message::Message> m)
                             {
                               on_message(s, *m);
                             },
                             [this](boost::system::error_code)
                             {
                               if (!finished)
                               {
                                 ++errors;
                               }
                             }));
      });
    }

    void on_message(Session& session, const cipple::message::Message& msg)
    {
      using cipple::message::MessageType;
      switch (msg.type())
      {
      case MessageType::kNotLeaderResponse:
      case MessageType::kRetryResponse:
        ++errors;
        finish();
        break;
      case MessageType::kSubscribeResponse:
        {
          const auto& resp{static_cast<const cipple::message::SubscribeResponse&>(msg)};
          if (resp.status() != cipple::message::SubscribeStatus::kAccepted)
          {
            ++errors;
            finish();
          }
          break;
        }
      case MessageType::kPutResponse:
        {
          const auto& result{static_cast<const cipple::message::PutResponse&>(msg).result()};
          const auto entry{publications.find(msg.uuid())};
          if (!result.success() || entry == publications.end() || entry->second.confirmed)
          {
            ++errors;
            finish();
            break;
          }
          auto& publication{entry->second};
          if (publication.revision && publication.revision != *result.revision())
          {
            ++errors;
          }
          publication.revision = *result.revision();
          publication.confirmed = true;
          ++responses;
          if (responses == total_puts() && converged == subs)
          {
            finish();
          }
          break;
        }
      case MessageType::kDispatchRequest:
        {
          const auto& d{static_cast<const cipple::message::DispatchRequest&>(msg)};
          const auto now{Clock::now()};
          if (d.state().application_name() != app || d.state().key() != key)
          {
            ++errors;
            finish();
            break;
          }
          const auto [subscriber, initial]{last_seen.try_emplace(&session, 0)};
          const auto& value{d.state().value()};
          if (!initial && value && value->size() >= 16)
          {
            const auto bytes{reinterpret_cast<const std::uint8_t*>(value->data())};
            const auto it{publications.find(Uuid::from_bytes(std::span<const std::uint8_t, 16>{bytes, 16}))};
            if (it != publications.end() && it->second.index + 1 > subscriber->second)
            {
              auto& publication{it->second};
              const auto revision{*d.state().revision().modified()};
              if (publication.revision && publication.revision != revision)
              {
                ++errors;
              }
              publication.revision = revision;
              const auto index{publication.index};
              subscriber->second = index + 1;
              if (index >= warmup)
              {
                last_recv = now;
                lats.push_back(std::chrono::duration<double, std::milli>(now - t_pub[index]).count());
                converged += index + 1 == total_puts();
              }
            }
          }
          if (session.async_send(cipple::message::DispatchResponse{d.uuid(), true}))
          {
            ++errors;
          }
          if (initial)
          {
            ++ready;
            maybe_start();
          }
          if (converged == subs && responses == total_puts())
          {
            finish();
          }
          break;
        }
      default:
        break;
      }
    }

    void maybe_start()
    {
      if (started || !pub_up || ready < subs)
      {
        return;
      }
      started = true;
      arm_deadline();
      send_next();
    }

    void send_next()
    {
      if (finished || seq >= total_puts())
      {
        return;
      }
      const auto id{Uuid::generate_v7()};
      publications.emplace(id, Publication{seq});
      // Link each delivered value to the original PUT even if its reply arrives later.
      std::string value{reinterpret_cast<const char*>(id.bytes().data()), id.bytes().size()};
      value.append(value_bytes > value.size() ? value_bytes - value.size() : 0, 'x');
      t_pub.push_back(Clock::now());
      last_pub = Clock::now();
      if (pub_session->async_send(cipple::message::PutRequest{id, app, key, std::move(value)}))
      {
        ++errors;
      }
      ++seq;
      pace.expires_after(gap);
      pace.async_wait([this](boost::system::error_code ec)
      {
        if (!ec)
        {
          send_next();
        }
      });
    }

    void finish()
    {
      if (finished)
      {
        return;
      }
      finished = true;
      const auto wall{std::chrono::duration<double, std::milli>(Clock::now() - wall_start).count()};
      const auto drain{converged == subs ? std::chrono::duration<double, std::milli>(last_recv - last_pub).count() : -1};
      const auto coverage{total_pairs() ? lats.size() * 100.0 / total_pairs() : 0.0};
      std::printf("drive done: ready=%zu/%zu ops=%zu warmup=%zu\n", ready, subs, ops, warmup);
      std::printf("  final state: %zu/%zu subscribers\n", converged, subs);
      std::printf("  pairs %zu/%zu coverage=%.1f%%\n", lats.size(), total_pairs(), coverage);
      std::printf("  pair ms:  p50=%.2f p95=%.2f p99=%.2f\n", pct(lats, 0.5), pct(lats, 0.95), pct(lats, 0.99));
      std::printf("  drain=%.0fms wall=%.0fms responses=%zu errors=%zu\n",
                  drain, wall, responses, errors);
      pace.cancel();
      deadline.cancel();
      heartbeat.cancel();
      if (pub_session)
      {
        pub_session->close();
      }
      for (auto& s : sub_sessions)
      {
        s->close();
      }
      pub_session.reset();
      sub_sessions.clear();
      io.stop();
    }
  };
}

namespace cipple::bench
{
  int drive(std::span<const char* const> args)
  {
    Driver d;
    const auto server{arg_string(args, "--server")};
    if (server.empty())
    {
      std::fprintf(stderr, "usage: cipple_bench drive --server host:port [--app A] [--key K] "
                   "[--subs N] [--ops M] [--warmup W] [--gap-ms G] [--value-bytes B] "
                   "[--deadline-ms D]\n");
      return 2;
    }
    const auto colon{server.rfind(':')};
    const auto host{server.substr(0, colon)};
    const auto port{server.substr(colon + 1)};
    d.app = arg_string(args, "--app", "bench");
    d.key = arg_string(args, "--key", "k");
    d.subs = arg_count(args, "--subs", 1);
    d.ops = arg_count(args, "--ops", 20);
    d.warmup = arg_count(args, "--warmup", 5);
    d.value_bytes = arg_count(args, "--value-bytes", 256);
    d.gap = std::chrono::milliseconds{arg_count(args, "--gap-ms", 50)};
    d.deadline_ms = std::chrono::milliseconds{arg_count(args, "--deadline-ms", 15000)};
    if (!d.ops || !d.subs || d.value_bytes < 16 || d.deadline_ms.count() <= 0)
    {
      std::fprintf(stderr, "drive requires subscribers, measured writes, a positive deadline and at least 16 payload bytes\n");
      return 2;
    }

    asio::ip::tcp::resolver resolver{d.io};
    const auto endpoints{resolver.resolve(host, port)};
    d.connect_all(endpoints.begin()->endpoint());
    d.io.run();
    return d.errors == 0 && d.converged == d.subs && d.responses == d.total_puts() ? 0 : 1;
  }
}
