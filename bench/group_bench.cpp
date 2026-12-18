#include "benches.hpp"

#include <boost/asio.hpp>
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <set>
#include <vector>

#include "client.hpp"

namespace cipple::bench
{
  int group(const std::span<const char* const> args)
  {
    namespace asio = boost::asio;
    using Clock = std::chrono::steady_clock;
    using client::Client;
    const auto server{arg_string(args, "--server")};
    const auto split{server.rfind(':')};
    const auto count{arg_count(args, "--subs", 17)};
    const auto slots{arg_count(args, "--slots", 16)};
    const auto ops{arg_count(args, "--ops", 20)};
    const std::chrono::milliseconds timeout{arg_count(args, "--deadline-ms", 15000)};
    if (split == std::string::npos || !count || !ops || slots > 64 || timeout.count() <= 0)
    {
      return 2;
    }
    asio::io_context io;
    boost::system::error_code error;
    const auto addresses{asio::ip::tcp::resolver{io}.resolve(server.substr(0, split), server.substr(split + 1), error)};
    if (error || addresses.empty())
    {
      return 2;
    }
    const auto endpoint{addresses.begin()->endpoint()};
    const auto wait = [&](auto complete)
    {
      const auto deadline{Clock::now() + timeout};
      while (!complete() && Clock::now() < deadline && io.run_one_until(deadline))
      {
      }
      return complete();
    };

    const auto key{std::string{"group-bench"}};
    std::vector<std::shared_ptr<Client>> clients;
    std::vector<std::size_t> seen(count);
    std::set<asio::ip::tcp::endpoint> sources;
    std::size_t received{0};
    std::string expected;
    client::ClientOptions options;
    if (slots)
    {
      options.relay_port = 0;
      options.relay_slots = static_cast<std::uint16_t>(slots);
    }
    const auto writer{Client::start(io, endpoint)};
    // Admit sequentially so the measurement compares settled groups, not a startup burst.
    for (std::size_t i{0}; i < count; ++i)
    {
      auto& subscriber{clients.emplace_back(Client::start(io, endpoint, {}, options))};
      subscriber->subscribe("bench", key, [&, i](const entity::ConfigurationState& state)
      {
        if (expected.empty() || (state.value() && *state.value() == expected))
        {
          if (seen[i] == 0)
          {
            ++received;
            seen[i] = 1;
          }
        }
        return true;
      });
      if (!wait([&] { return received == i + 1 && writer->is_connected(); }))
      {
        std::fprintf(stderr, "admission timeout at %zu\n", i);
        return 1;
      }
      sources.insert(*subscriber->remote_endpoint());
    }
    std::vector<double> elapsed;
    for (std::size_t op{0}; op < ops; ++op)
    {
      std::ranges::fill(seen, 0);
      received = 0;
      expected = Uuid::generate().to_string();
      bool done{false}, success{false};
      const auto start{Clock::now()};
      writer->put("bench", key, expected, [&](const auto ec, const auto result)
      {
        done = true;
        success = !ec && result.success();
      });
      if (!wait([&] { return done && (!success || received == count); }) || !success)
      {
        std::fprintf(stderr, "publication %zu failed, received %zu/%zu\n", op, received, count);
        return 1;
      }
      elapsed.push_back(std::chrono::duration<double, std::milli>(Clock::now() - start).count());
    }
    std::ranges::sort(elapsed);
    std::printf("subscribers=%zu slots=%zu subscription_sources=%zu ops=%zu p50_ms=%.3f p95_ms=%.3f\n",
                count, slots, sources.size(), ops, elapsed[ops / 2], elapsed[ops * 95 / 100]);
    for (const auto& subscriber : clients)
    {
      subscriber->stop();
    }
    writer->stop();
    return 0;
  }
}
