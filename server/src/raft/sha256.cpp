#include "raft/sha256.hpp"

#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <bcrypt.h>

#include <fstream>
#include <stdexcept>
#include <system_error>
#include <vector>

namespace cipple::raft
{
  namespace
  {
    struct Sha256Context
    {
      Sha256Context()
      {
        auto status{BCryptOpenAlgorithmProvider(&algorithm, BCRYPT_SHA256_ALGORITHM, nullptr, 0)};
        if (status < 0)
        {
          throw std::system_error{static_cast<int>(status), std::system_category(), "open BCrypt SHA-256"};
        }
        DWORD object_size{0};
        DWORD copied{0};
        status = BCryptGetProperty(algorithm, BCRYPT_OBJECT_LENGTH, reinterpret_cast<PUCHAR>(&object_size),
                                   sizeof(object_size), &copied, 0);
        if (status < 0 || copied != sizeof(object_size))
        {
          throw std::system_error{static_cast<int>(status), std::system_category(), "query BCrypt hash size"};
        }
        object.resize(object_size);
        status = BCryptCreateHash(algorithm, &hash, object.data(), object_size, nullptr, 0, 0);
        if (status < 0)
        {
          throw std::system_error{static_cast<int>(status), std::system_category(), "create BCrypt hash"};
        }
      }

      ~Sha256Context() noexcept
      {
        if (hash != nullptr)
        {
          BCryptDestroyHash(hash);
        }
        if (algorithm != nullptr)
        {
          BCryptCloseAlgorithmProvider(algorithm, 0);
        }
      }

      Sha256Context(const Sha256Context&) = delete;
      Sha256Context& operator=(const Sha256Context&) = delete;

      void update(const std::span<const std::uint8_t> bytes) const
      {
        if (!bytes.empty())
        {
          const auto status{
            BCryptHashData(hash, const_cast<PUCHAR>(reinterpret_cast<const UCHAR*>(bytes.data())),
                           static_cast<ULONG>(bytes.size()), 0)
          };
          if (status < 0)
          {
            throw std::system_error{static_cast<int>(status), std::system_category(), "update BCrypt hash"};
          }
        }
      }

      std::array<std::uint8_t, 32> finish() const
      {
        std::array<std::uint8_t, 32> digest{};
        const auto status{BCryptFinishHash(hash, digest.data(), static_cast<ULONG>(digest.size()), 0)};
        if (status < 0)
        {
          throw std::system_error{static_cast<int>(status), std::system_category(), "finish BCrypt hash"};
        }
        return digest;
      }

      BCRYPT_ALG_HANDLE algorithm{nullptr};
      BCRYPT_HASH_HANDLE hash{nullptr};
      std::vector<UCHAR> object;
    };
  }

  std::array<std::uint8_t, 32> sha256(const std::span<const std::uint8_t> bytes)
  {
    Sha256Context hash;
    hash.update(bytes);
    return hash.finish();
  }

  std::array<std::uint8_t, 32> sha256_file(const std::filesystem::path& path, const std::uint64_t expected_size)
  {
    std::ifstream input{path, std::ios::binary};
    if (!input)
    {
      throw std::runtime_error{"cannot open snapshot image"};
    }
    Sha256Context hash;
    std::array<char, 256u << 10> chunk{};
    std::uint64_t total{0};
    while (input)
    {
      input.read(chunk.data(), static_cast<std::streamsize>(chunk.size()));
      const auto count{input.gcount()};
      if (count > 0)
      {
        total += static_cast<std::uint64_t>(count);
        hash.update({reinterpret_cast<const std::uint8_t*>(chunk.data()), static_cast<std::size_t>(count)});
      }
    }
    if (!input.eof())
    {
      throw std::runtime_error{"cannot read snapshot image"};
    }
    if (total != expected_size)
    {
      throw std::runtime_error{"snapshot image size does not match its manifest"};
    }
    return hash.finish();
  }
}
