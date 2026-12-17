#pragma once
#include "limits.hpp"

namespace dt::execution {
using namespace safety;
inline constexpr auto capital=process_cap;
inline constexpr unsigned active=working, tokens=single, token_capacity=single;
inline constexpr auto refill=period;
inline constexpr bool priority=true,merge=true;
} // namespace dt::execution
