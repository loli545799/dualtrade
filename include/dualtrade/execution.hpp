#pragma once
#if defined(DT_BUILD_LOOPBACK) || defined(DT_LIMITS_LOOPBACK) || defined(DT_CONTEXT_LOOPBACK)
#error "Incompatible production execution policy"
#endif
#define DT_LIMITS_PRODUCTION 1
#include "limits.hpp"

namespace dt::execution {
using namespace safety;
inline constexpr auto capital=process_cap;
inline constexpr unsigned active=working, tokens=single, token_capacity=single;
inline constexpr auto refill=period;
inline constexpr bool priority=true,merge=true;
} // namespace dt::execution
