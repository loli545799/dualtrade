#pragma once
#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>

namespace dt {
enum class Side { buy, sell };
using Fixed = std::int64_t;
constexpr Fixed unit = 100'000'000;
enum class AmountError { none, invalid, overflow };
AmountError parse_amount(std::string_view,Fixed&) noexcept;
Fixed decimal(std::string_view text);
std::string format(Fixed value);
using Clock = std::chrono::steady_clock;
std::int64_t now_ms();
} // namespace dt
