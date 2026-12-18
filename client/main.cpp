#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/address.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/signal_set.hpp>
#include <boost/asio/steady_timer.hpp>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client.hpp"
#include "entity/configuration_state.hpp"
#include "protocol/membership/messages.hpp"
#include "sharding/shard_layout.hpp"

namespace
{
  constexpr std::string_view kUsage{
    "Usage: cipple_client [OPTIONS] PORT|IP:PORT[,IP:PORT...] put APP KEY VALUE\n"
    "       cipple_client [OPTIONS] ENDPOINT get|delete APP KEY\n"
    "       cipple_client [OPTIONS] [--unsubscribe-after COUNT] ENDPOINT subscribe APP KEY\n"
    "       cipple_client [OPTIONS] --shards FILE COMMAND APP KEY [ARGS...]\n"
    "Options: --shards FILE (route by APP and KEY; omit ENDPOINT), --selector random|ordered|hash (alias --route)\n"
    "         --timeout-ms MS, --verbose, --request-id UUIDv7 (write command)\n"
    "         --if-absent or --if-revision N (put and delete, positive modification revision)\n"
    "         --heartbeat-ms MS (subscribe, defaults to 5000 when idle)\n"
    "         --relay-member, --relay-port PORT (candidate, 0 selects a port), --relay-slots N (default 16, max 64)\n"
    "Shard mode uses only the selected shard's application endpoints; wrong-shard replies are fatal.\n"
    "Ctrl+C unsubscribes on the active subscription connection.\n"
    "Retry an uncertain write within 60 seconds with the same UUIDv7, content and condition.\n"
  };

  namespace asio = boost::asio;
  using asio::ip::tcp;
  using boost::system::error_code;
  using cipple::Uuid;
  using cipple::client::Client;
  using cipple::entity::WriteCondition;
  using cipple::entity::WriteResult;
  using cipple::entity::WriteStatus;

  enum class Command
  {
    kPut,
    kGet,
    kDelete,
    kSubscribe,
  };

  enum class Selector
  {
    kRandom,
    kOrdered,
    kHash,
  };

  struct Options
  {
    std::vector<tcp::endpoint> endpoints;
    std::map<std::uint32_t, tcp::endpoint> members;
    Command command{Command::kGet};
    std::optional<Selector> selector;
    std::string application;
    std::string key;
    std::string value;
    bool relay_member{false};
    std::optional<std::uint16_t> relay_port;
    std::optional<std::uint16_t> relay_slots;
    cipple::client::WriteOptions write;
    std::optional<std::uint64_t> unsubscribe_after;
    std::optional<std::chrono::milliseconds> heartbeat_interval;
    std::optional<std::filesystem::path> shard_layout;
    std::chrono::milliseconds timeout{std::chrono::seconds{10}};
    bool verbose{false};
  };

  bool writes_configuration(const Command command) noexcept
  {
    return command == Command::kPut || command == Command::kDelete;
  }

  template <typename Integer>
  Integer parse_integer(const std::string_view value, const char* error)
  {
    if (!value.empty())
    {
      Integer parsed{};
      const auto* end{value.data() + value.size()};
      const auto result{std::from_chars(value.data(), end, parsed)};
      if (result.ec == std::errc{} && result.ptr == end)
      {
        return parsed;
      }
    }
    throw std::invalid_argument{error};
  }

  tcp::endpoint parse_endpoint(const std::string_view input)
  {
    const auto separator{input.rfind(':')};
    const auto port_string{separator == std::string_view::npos ? input : input.substr(separator + 1)};
    const auto port{parse_integer<std::uint16_t>(port_string, "Port must be an integer from 1 to 65535")};
    if (port == 0)
    {
      throw std::invalid_argument{"Port must be an integer from 1 to 65535"};
    }
    if (separator == std::string_view::npos)
    {
      return {asio::ip::address_v4::loopback(), port};
    }

    auto host{input.substr(0, separator)};
    if (host == "localhost")
    {
      return {asio::ip::address_v4::loopback(), port};
    }
    if (host.starts_with('[') && host.ends_with(']'))
    {
      host.remove_prefix(1);
      host.remove_suffix(1);
    }
    else if (host.find(':') != std::string_view::npos)
    {
      throw std::invalid_argument{"Enclose IPv6 addresses in brackets"};
    }
    error_code error;
    const auto address{asio::ip::make_address(host, error)};
    if (error)
    {
      throw std::invalid_argument{"Invalid server IP address"};
    }
    return {address, port};
  }

  std::vector<tcp::endpoint> parse_endpoints(std::string_view addresses)
  {
    std::vector<tcp::endpoint> endpoints;
    for (;;)
    {
      const auto comma{addresses.find(',')};
      auto endpoint{parse_endpoint(addresses.substr(0, comma))};
      if (std::ranges::find(endpoints, endpoint) == endpoints.end())
      {
        endpoints.push_back(std::move(endpoint));
      }
      if (comma == std::string_view::npos)
      {
        return endpoints;
      }
      addresses.remove_prefix(comma + 1);
    }
  }

  std::vector<tcp::endpoint> application_endpoints(const cipple::sharding::Shard& shard)
  {
    std::vector<tcp::endpoint> endpoints;
    endpoints.reserve(shard.members.size());
    for (const auto& member : shard.members)
    {
      endpoints.push_back(member.application);
    }
    return endpoints;
  }

  std::uint64_t key_hash(const std::string_view application, const std::string_view key) noexcept
  {
    constexpr std::uint64_t prime{1099511628211ULL};
    std::uint64_t hash{14695981039346656037ULL};
    for (const auto part : {application, key})
    {
      for (const auto byte : part)
      {
        hash = (hash ^ static_cast<unsigned char>(byte)) * prime;
      }
      hash *= prime; // CLI arguments cannot contain the NUL separator.
    }
    return hash;
  }

  Options parse_options(const int argc, char** argv)
  {
    Options options;
    int index{1};
    while (index < argc && std::string_view{argv[index]}.starts_with("--"))
    {
      const std::string_view flag{argv[index++]};
      if (flag == "--relay-member")
      {
        options.relay_member = true;
        continue;
      }
      if (flag == "--verbose")
      {
        options.verbose = true;
        continue;
      }
      if ((flag == "--if-absent" || flag == "--if-revision") && !options.write.condition.unconditional())
      {
        throw std::invalid_argument{"Specify at most one write condition"};
      }
      if (flag == "--if-absent")
      {
        options.write.condition = WriteCondition::if_absent();
        continue;
      }
      if (index == argc)
      {
        throw std::invalid_argument{"Missing value for " + std::string{flag}};
      }
      const std::string_view value{argv[index++]};
      if (flag == "--shards")
      {
        options.shard_layout = std::filesystem::path{std::string{value}};
      }
      else if (flag == "--relay-port")
      {
        options.relay_port = parse_integer<std::uint16_t>(value, "Invalid relay port");
      }
      else if (flag == "--relay-slots")
      {
        options.relay_slots = parse_integer<std::uint16_t>(value, "Invalid relay slot count");
        if (!*options.relay_slots || *options.relay_slots > cipple::message::kMaxMembers)
        {
          throw std::invalid_argument{"Relay slots must be between 1 and 64"};
        }
      }
      else if (flag == "--if-revision")
      {
        const auto revision{parse_integer<std::int64_t>(value, "Invalid modification revision")};
        options.write.condition = WriteCondition::if_revision(revision);
      }
      else if (flag == "--request-id")
      {
        options.write.request_id = Uuid::parse(value);
        if (!options.write.request_id || !options.write.request_id->timestamp_ms())
        {
          throw std::invalid_argument{"--request-id requires a UUIDv7"};
        }
      }
      else if (flag == "--timeout-ms")
      {
        const auto milliseconds{parse_integer<std::uint32_t>(value, "Invalid request timeout")};
        if (milliseconds == 0)
        {
          throw std::invalid_argument{"Request timeout must be positive"};
        }
        options.timeout = std::chrono::milliseconds{milliseconds};
      }
      else if (flag == "--heartbeat-ms")
      {
        const auto milliseconds{parse_integer<std::uint32_t>(value, "Invalid heartbeat interval")};
        if (milliseconds == 0)
        {
          throw std::invalid_argument{"Heartbeat interval must be positive"};
        }
        options.heartbeat_interval = std::chrono::milliseconds{milliseconds};
      }
      else if ((flag == "--selector" || flag == "--route") && (value == "ordered" || value == "hash" || value == "random"))
      {
        options.selector = value == "hash" ? Selector::kHash
          : value == "random" ? Selector::kRandom : Selector::kOrdered;
      }
      else if (flag == "--selector" || flag == "--route")
      {
        throw std::invalid_argument{"Expected random, ordered or hash for " + std::string{flag}};
      }
      else if (flag == "--unsubscribe-after")
      {
        options.unsubscribe_after = parse_integer<std::uint64_t>(value, "Invalid unsubscribe delivery count");
      }
      else
      {
        throw std::invalid_argument{"Unknown option " + std::string{flag}};
      }
    }
    if (options.shard_layout)
    {
      if (argc - index < 3)
      {
        throw std::invalid_argument{"Expected command, application and key after --shards"};
      }
    }
    else
    {
      if (argc - index < 4)
      {
        throw std::invalid_argument{"Expected endpoints, command, application and key"};
      }
      options.endpoints = parse_endpoints(argv[index++]);
    }
    const std::string_view command{argv[index++]};
    options.application = argv[index++];
    options.key = argv[index++];
    const int arguments{argc - index};
    if (command == "put" && arguments == 1)
    {
      options.command = Command::kPut;
      options.value = argv[index];
    }
    else if (command == "get" && arguments == 0)
    {
      options.command = Command::kGet;
    }
    else if (command == "delete" && arguments == 0)
    {
      options.command = Command::kDelete;
    }
    else if (command == "subscribe" && arguments == 0)
    {
      options.command = Command::kSubscribe;
    }
    else
    {
      throw std::invalid_argument{"Invalid command or arguments"};
    }

    if ((options.relay_member || options.relay_port || options.unsubscribe_after || options.heartbeat_interval)
        && options.command != Command::kSubscribe)
    {
      throw std::invalid_argument{"Relay, unsubscribe and heartbeat options apply to subscriptions"};
    }
    if (!options.write.condition.unconditional() && !writes_configuration(options.command))
    {
      throw std::invalid_argument{"--if-absent and --if-revision require put or delete"};
    }
    if (options.write.request_id && !writes_configuration(options.command))
    {
      throw std::invalid_argument{"--request-id requires a write command"};
    }
    if (options.relay_slots && !options.relay_port)
    {
      throw std::invalid_argument{"--relay-slots requires --relay-port"};
    }
    if (options.shard_layout)
    {
      const auto layout{cipple::sharding::ShardLayout::load(*options.shard_layout)};
      const auto& shard{layout.route(options.application, options.key)};
      options.endpoints = application_endpoints(shard);
      for (const auto& member : shard.members)
      {
        options.members.emplace(static_cast<std::uint32_t>(member.id), member.application);
      }
    }
    if (options.selector == Selector::kHash)
    {
      const auto selected{key_hash(options.application, options.key) % options.endpoints.size()};
      std::rotate(options.endpoints.begin(), options.endpoints.begin() +
                  static_cast<std::vector<tcp::endpoint>::difference_type>(selected), options.endpoints.end());
    }
    return options;
  }

  int run(const Options& options)
  {
    const bool watching{options.command == Command::kSubscribe};
    const bool writing{writes_configuration(options.command)};
    auto write_options{options.write};
    asio::io_context context;
    asio::steady_timer deadline{context, options.timeout};
    asio::signal_set signals{context, SIGINT, SIGTERM};
    int result{1};
    std::shared_ptr<Client> client;
    std::uint64_t deliveries{0};
    bool command_started{false};
    bool unsubscribing{false};
    bool waiting_for_capacity{false};
    bool finished{false};

    const auto finish{
      [&](const int status)
      {
        finished = true;
        result = status;
        deadline.cancel();
        context.stop();
      }
    };
    const auto report_error{
      [&](const error_code error)
      {
        if (finished)
        {
          return;
        }
        const bool wrong_shard{
          error == cipple::client::make_error_code(cipple::client::ClientError::kWrongShard)
        };
        if (writing && command_started && !wrong_shard && error != cipple::client::ClientError::kClientBusy
            && error != asio::error::message_size)
        {
          std::cerr << "Write result unknown for " << write_options.request_id->to_string()
            << ". Within the original write window, retry with the same --request-id and "
            << (options.shard_layout ? "the same shard layout.\n" : "the same cluster endpoint list.\n");
        }
        if (error == asio::error::timed_out && options.endpoints.size() == 1 && !watching)
        {
          if (options.shard_layout)
          {
            std::cerr << "If this endpoint is a follower, check that the shard layout lists every application endpoint "
              "in the shard; redirect addresses are not trusted.\n";
          }
          else
          {
            std::cerr << "If this endpoint is a follower, provide a comma-separated list of the cluster's "
              "application endpoints; redirect addresses are not trusted.\n";
          }
        }
        std::cerr << (error == asio::error::timed_out ? "Request timed out" : error.message()) << '\n';
        finish(1);
      }
    };
    const auto on_write{
      [&](const error_code error, const WriteResult outcome)
      {
        if (finished)
        {
          return;
        }
        if (error)
        {
          report_error(error);
          return;
        }
        switch (outcome.status())
        {
        case WriteStatus::kApplied:
          if (options.verbose)
          {
            std::cerr << "Committed revision " << *outcome.revision() << '\n';
          }
          std::cout << "OK\n";
          finish(0);
          return;
        case WriteStatus::kVersionConflict:
          std::cerr << "Version conflict\n";
          break;
        case WriteStatus::kRequestConflict:
          std::cerr << "Request UUID already used for a different command\n";
          break;
        case WriteStatus::kExpired:
          std::cerr << "Write request expired. An earlier attempt may have committed. Check the current state with GET.\n";
          break;
        case WriteStatus::kInvalidTimestamp:
          std::cerr << "Invalid write timestamp. Check the UUIDv7 and the client and cluster clocks.\n";
          break;
        case WriteStatus::kCapacityExceeded:
          std::cerr << "Configuration capacity exceeded. Free space and issue a new write.\n";
          break;
        case WriteStatus::kRejected:
          std::cerr << "Request rejected\n";
          break;
        }
        finish(1);
      }
    };
    const auto unsubscribe{
      [&]
      {
        if (unsubscribing || finished)
        {
          return;
        }
        unsubscribing = true;
        if (!client || !client->is_connected())
        {
          finish(0);
          return;
        }
        client->unsubscribe(options.application, options.key, [&](const error_code error, const bool success)
        {
          if (error)
          {
            report_error(error);
          }
          else if (!success)
          {
            std::cerr << "Unsubscribe rejected\n";
            finish(1);
          }
          else
          {
            std::cout << "Unsubscribed" << std::endl;
            finish(0);
          }
        });
      }
    };

    deadline.async_wait([&](const error_code error)
    {
      if (!error)
      {
        report_error(asio::error::timed_out);
      }
    });
    signals.async_wait([&](const error_code error, const int signal)
    {
      if (!error)
      {
        if (watching)
        {
          unsubscribe();
        }
        else
        {
          finish(128 + signal);
        }
      }
    });

    const auto report_revision{[&](const cipple::entity::StateRevision& revision)
    {
      if (options.verbose)
      {
        std::cerr << "Observed revision " << revision.observed();
        if (const auto modified{revision.modified()})
        {
          std::cerr << ", modification revision " << *modified;
        }
        std::cerr << '\n';
      }
    }};
    const auto display{
      [&](const error_code error, const cipple::entity::ConfigurationState* result)
      {
        if (finished)
        {
          return;
        }
        if (error)
        {
          report_error(error);
        }
        else
        {
          report_revision(result->revision());
          if (!result->value())
          {
            std::cerr << "Configuration not found\n";
            finish(1);
            return;
          }
          std::cout << *result->value() << '\n';
          finish(0);
        }
      }
    };
    const auto on_connected{
      [&]
      {
        if (finished)
        {
          return;
        }
        const auto endpoint{client->remote_endpoint()};
        if (options.verbose || options.endpoints.size() > 1 || watching)
        {
          std::cerr << "Connected to " << *endpoint << '\n';
        }
        if (!watching)
        {
          if (command_started)
          {
            return;
          }
          if (writing)
          {
            if (!write_options.request_id)
            {
              write_options.request_id = Uuid::generate_v7();
            }
            if (options.verbose)
            {
              std::cerr << "Write request ID " << write_options.request_id->to_string() << '\n';
            }
          }
          command_started = true;
        }

        switch (options.command)
        {
        case Command::kPut:
          client->put(options.application, options.key, options.value, on_write, write_options);
          break;
        case Command::kGet:
          client->get(options.application, options.key, display);
          break;
        case Command::kDelete:
          client->erase(options.application, options.key, on_write, write_options);
          break;
        case Command::kSubscribe:
          break;
        }
      }
    };

    const auto endpoint_count{static_cast<std::chrono::milliseconds::rep>(options.endpoints.size())};
    const auto connect_timeout{
      std::clamp(options.timeout / endpoint_count,
                 std::chrono::milliseconds{1}, std::chrono::milliseconds{5000})
    };
    cipple::client::ClientOptions sdk_options{
      .request_timeout = options.timeout, .connect_timeout = connect_timeout,
      .relay_member = options.relay_member, .relay_port = options.relay_port,
      .shuffle_replicas = options.selector ? *options.selector == Selector::kRandom : watching,
      .members = options.members
    };
    if (options.heartbeat_interval)
    {
      sdk_options.heartbeat_interval = *options.heartbeat_interval;
    }
    if (options.relay_slots)
    {
      sdk_options.relay_slots = *options.relay_slots;
    }
    client = Client::start_any(context, options.endpoints, {
                                 .on_connected = on_connected,
                                 .on_disconnected = [&](const error_code error)
                                 {
                                   if (watching)
                                   {
                                     std::cerr << "Disconnected: " << error.message() << '\n';
                                   }
                                 },
                                 .on_rejected = [](const cipple::entity::ConfigurationState& rejected)
                                 {
                                   std::cerr << "Application rejected revision " << rejected.revision().observed()
                                     << "; awaiting retry\n";
                                 },
                               }, sdk_options);
    if (watching)
    {
      client->subscribe(options.application, options.key,
        [&](const cipple::entity::ConfigurationState& state)
        {
          if (finished || unsubscribing)
          {
            return false;
          }
          report_revision(state.revision());
          if (state.value())
          {
            std::cout << *state.value() << std::endl;
          }
          else
          {
            std::cout << "<absent>" << std::endl;
          }
          if (!std::cout)
          {
            return false;
          }
          ++deliveries;
          if (options.unsubscribe_after && deliveries == *options.unsubscribe_after)
          {
            asio::post(context, unsubscribe);
          }
          return true;
        },
        [&](const error_code error, const bool success)
        {
          if (error == cipple::client::ClientError::kServerBusy || error == cipple::client::ClientError::kClientBusy)
          {
            if (!std::exchange(waiting_for_capacity, true))
            {
              std::cerr << "Subscription capacity exhausted, retrying\n";
            }
          }
          else if (error)
          {
            report_error(error);
          }
          else if (!success)
          {
            std::cerr << "Subscribe rejected\n";
            finish(1);
          }
          else
          {
            deadline.cancel();
            waiting_for_capacity = false;
            std::cout << "Subscribed" << std::endl;
            if (options.unsubscribe_after && *options.unsubscribe_after == 0)
            {
              unsubscribe();
            }
          }
        });
    }
    context.run();
    return result;
  }
}

int main(const int argc, char** argv)
{
  if (argc == 2 && (std::string_view{argv[1]} == "--help" || std::string_view{argv[1]} == "-h"))
  {
    std::cout << kUsage;
    return 0;
  }
  Options options;
  try
  {
    options = parse_options(argc, argv);
  }
  catch (const std::invalid_argument& error)
  {
    std::cerr << error.what() << '\n' << kUsage;
    return 2;
  }
  catch (const std::runtime_error& error)
  {
    std::cerr << error.what() << '\n';
    return 1;
  }
  try
  {
    return run(options);
  }
  catch (const std::exception& error)
  {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
