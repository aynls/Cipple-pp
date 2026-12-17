#pragma once
#include <array>
#include <cstdint>
#include <filesystem>
#include <span>

namespace cipple::raft
{
  std::array<std::uint8_t, 32> sha256(std::span<const std::uint8_t> bytes);
  std::array<std::uint8_t, 32> sha256_file(const std::filesystem::path& path, std::uint64_t expected_size);
}
